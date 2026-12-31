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

/* #12489: the top-procedures reads, raw, mid and hourly. */
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── top procedures ─────────────────────────── */

    /// <summary>
    /// Top procedure-stats groups over the window, a projection of the viewer's <c>TopProceduresSql</c>: group by (database, schema,
    /// object, type), rank by summed <c>delta_worker_time</c> (#3523). Reads base <c>procedure_stats</c> (no v_ view). $1 server_id,
    /// $2/$3 window (naive UTC), $4 top, $5 database list (NULL = all), $6 databases to leave out (NULL = none, #5633).
    /// </summary>
    public const string TopProceduresSql = $"""
        /* One pass over the window: the wide row of every group, the HAVING predicate, then the page's total order
           and LIMIT. The rank anchor is the chosen ranking's sum (TopRankings.Apply replaces it, exactly once), the
           CPU sum the tie-break. Both sort NULLS LAST (PostgreSQL leads a DESC sort with NULL), and the group key ends
           the ORDER BY so the order is total. */
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            {TopProceduresWideAggregates}
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
        /*TAG:object:database_name,schema_name,object_name*/
        /* #4394: same first-collection exclusion as TopQueriesSql — see its note. */
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
        GROUP BY database_name, schema_name, object_name, object_type
        HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
        ORDER BY $RANK$ DESC NULLS LAST, SUM(delta_worker_time) DESC NULLS LAST, database_name, schema_name, object_name, object_type
        LIMIT $4
        """;

    /// <summary>The rows the mid route ranks: settled whole hours <c>[$7, $8)</c> from <c>$HOURLY$</c>, raw edges <c>($2, $7)</c> and <c>[$8, $3]</c>.</summary>
    private const string TopProceduresMidPartsSql = $"""
        WITH parts AS (
            SELECT
                database_name,
                schema_name,
                object_name,
                worker_time_sum,
                elapsed_time_sum,
                execution_count_sum
            FROM $HOURLY$
            WHERE server_id = $1
            AND   f.bucket >= $7
            AND   f.bucket < $8
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            UNION ALL
            SELECT
                database_name,
                schema_name,
                object_name,
                delta_worker_time,
                delta_elapsed_time,
                delta_execution_count
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time < $7
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            UNION ALL
            /* #11966: the trailing edge is its own arm. Each edge is its own arm, so each seeks its own time range.
               $7 < $8 (the mid is at least MinHourlyMid), so no raw row falls in both arms. */
            SELECT
                database_name,
                schema_name,
                object_name,
                delta_worker_time,
                delta_elapsed_time,
                delta_execution_count
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time >= $8
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
        )
        """;

    /// <summary>
    /// #9147: pass 1 of <see cref="TopProceduresSql"/>, settled whole hours <c>[$7, $8)</c> from the interval-honest hourly rollup
    /// (<c>$HOURLY$</c>, the successor alone: <see cref="PlanProceduresHourlyMid"/>), raw edges <c>($2, $7)</c> and <c>[$8, $3]</c>.
    /// No <c>object_type</c> in the rollup: a winner holding two object types makes the caller read the raw statement.
    /// </summary>
    internal const string TopProceduresMidWinnersSql = $"""
        {TopProceduresMidPartsSql},
        winners AS MATERIALIZED (
            SELECT
                database_name AS win_database_name,
                schema_name AS win_schema_name,
                object_name AS win_object_name,
                $RANK$ AS rank_metric,
                SUM(worker_time_sum) AS rank_cpu
            FROM parts
            GROUP BY database_name, schema_name, object_name
            HAVING SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_schema_name, win_object_name
            LIMIT $4
        )
        """;

    /// <summary>
    /// #13236: the mid route's answer for named procedures: the ranking sums themselves, without the wide pass over raw. It returns the columns
    /// <see cref="TopProceduresKeyedAggregates"/> does. The parts know no object type, so a name with two of them is one row.
    /// </summary>
    internal const string TopProceduresMidKeyedSql = $"""
        {TopProceduresMidPartsSql}
        SELECT
            database_name,
            schema_name,
            object_name,
            NULL::text AS object_type,
            CAST(SUM(execution_count_sum) AS bigint) AS total_executions,
            CAST(SUM(worker_time_sum) AS bigint) AS total_cpu_us,
            CAST(SUM(elapsed_time_sum) AS bigint) AS total_elapsed_us
        FROM parts
        GROUP BY database_name, schema_name, object_name
        HAVING SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0
        ORDER BY $RANK$ DESC NULLS LAST, SUM(worker_time_sum) DESC NULLS LAST, database_name, schema_name, object_name
        LIMIT $4
        """;

    /// <summary>#13236: the figures of a read of named procedures, in place of <see cref="TopProceduresWideAggregates"/>.</summary>
    private const string TopProceduresKeyedAggregates = """
        CAST(SUM(delta_execution_count) AS bigint) AS total_executions,
        CAST(SUM(delta_worker_time) AS bigint) AS total_cpu_us,
        CAST(SUM(delta_elapsed_time) AS bigint) AS total_elapsed_us
        """;

    /// <summary>#9280: the wide row's aggregate columns after the four group keys, shared by the one-statement wide pass and the per-winner seek.</summary>
    private const string TopProceduresWideAggregates = """
        MAX(sql_handle) AS sql_handle,
        MAX(plan_handle) AS plan_handle,
        CAST(SUM(delta_execution_count) AS bigint) AS total_executions,
        CAST(SUM(delta_worker_time) AS bigint) AS total_cpu_us,
        CAST(SUM(delta_elapsed_time) AS bigint) AS total_elapsed_us,
        CAST(SUM(delta_logical_reads) AS bigint) AS total_reads,
        CAST(SUM(delta_logical_writes) AS bigint) AS total_writes,
        CAST(SUM(delta_physical_reads) AS bigint) AS total_physical_reads,
        CAST(SUM(delta_spills) AS bigint) AS total_spills,
        MIN(min_worker_time) AS min_worker_time,
        MAX(max_worker_time) AS max_worker_time,
        MIN(min_elapsed_time) AS min_elapsed_time,
        MAX(max_elapsed_time) AS max_elapsed_time,
        MAX(last_execution_time) AS last_execution_time,
        MAX(cached_time) AS cached_time,
        MIN(min_logical_reads) AS min_logical_reads,
        MAX(max_logical_reads) AS max_logical_reads,
        MIN(min_physical_reads) AS min_physical_reads,
        MAX(max_physical_reads) AS max_physical_reads,
        MIN(min_logical_writes) AS min_logical_writes,
        MAX(max_logical_writes) AS max_logical_writes,
        MIN(min_spills) AS min_spills,
        MAX(max_spills) AS max_spills
        """;

    /// <summary>The wide pass of <see cref="TopProceduresMidWinnersSql"/>: the wide row for the
    /// winners, from raw. On the mid route <c>win_object_type</c> does not exist, so the caller drops that one match line
    /// (<see cref="MidObjectTypeMatch"/>).</summary>
    private const string MidObjectTypeMatch = "AND object_type IS NOT DISTINCT FROM w.win_object_type";
    private const string TopProceduresWideSql = $"""
        /* The mid route's wide pass: the wide row for the winners, over the same window and filters, matched on the
           full key NULL-safely (any of the four can be NULL; a plain equality would drop that group). The
           COALESCE equality is only the hashable pre-filter (see TopQueriesSql); IS NOT DISTINCT FROM makes the
           match exact. This ORDER BY is the page's final order: the same keys as pass 1, group key last. */
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            {TopProceduresWideAggregates}
        FROM procedure_stats
        JOIN winners AS w
            ON  COALESCE(object_name, '') = COALESCE(w.win_object_name, '')
            AND database_name IS NOT DISTINCT FROM w.win_database_name
            AND schema_name IS NOT DISTINCT FROM w.win_schema_name
            AND object_name IS NOT DISTINCT FROM w.win_object_name
            AND object_type IS NOT DISTINCT FROM w.win_object_type
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
        GROUP BY database_name, schema_name, object_name, object_type
        ORDER BY MAX(w.rank_metric) DESC NULLS LAST, MAX(w.rank_cpu) DESC NULLS LAST, database_name, schema_name, object_name, object_type
        """;

    /// <summary>The seek arm's name match: the expression <see cref="ProcedureStatsNameIndex"/> keys, so each winner's rows are an index range.</summary>
    internal const string MidSeekNameMatch = "AND " + DurationTrendRouting.ProcedureFullNameSql + " = COALESCE(NULLIF(w.win_schema_name, '') || '.', '') || w.win_object_name";

    /// <summary>#14024: the seek route's first statement ends here: the winners' names in page order, which <see cref="BuildProceduresMidSeekWideSql"/> takes as values.</summary>
    private const string TopProceduresMidWinnerNamesSql = """
        SELECT win_database_name, win_schema_name, win_object_name
        FROM winners
        ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_schema_name, win_object_name
        """;

    /// <summary>
    /// #14024: one arm of the older hours. <c>$NAMED$</c> keeps it to the winners' names ($10) or to rows without a name. The names are bound values
    /// because only a value known at plan time is compared with a compressed batch's min and max <c>object_name</c>.
    /// </summary>
    private const string TopProceduresMidOlderArmSql = $"""
            SELECT
                database_name,
                schema_name,
                object_name,
                object_type,
                {TopProceduresWideAggregates},
                MIN(w.win_rank) AS win_rank
            FROM procedure_stats
            JOIN winners AS w
                ON  COALESCE(object_name, '') = COALESCE(w.win_object_name, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND object_name IS NOT DISTINCT FROM w.win_object_name
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time < $9
            AND   $NAMED$
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            GROUP BY database_name, schema_name, object_name, object_type
            UNION ALL
        """;

    /// <summary>
    /// #9280: <see cref="TopProceduresWideSql"/> for the mid route when the store has <see cref="ProcedureStatsNameIndex"/>. Rows
    /// before $9 (<see cref="SeekBoundary"/>, compressed, no B-tree) keep the join, later rows seek the index per winner (LATERAL).
    /// NULL database or object winners are read NULL-safely. The arms sum disjoint rows, so the outer group returns the
    /// one-statement pass's row. $4, $7 and $8 are the winners' database, schema and object names in page order (#14024).
    /// </summary>
    private const string TopProceduresMidSeekWideSql = $"""
        /* #9280: the winners' wide rows, the uncompressed part by index seek (see TopProceduresWideSql for the columns). */
        WITH winners AS MATERIALIZED (
            SELECT win_database_name, win_schema_name, win_object_name, win_rank
            FROM unnest($4::text[], $7::text[], $8::text[]) WITH ORDINALITY AS n(win_database_name, win_schema_name, win_object_name, win_rank)
        )
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            MAX(sql_handle) AS sql_handle,
            MAX(plan_handle) AS plan_handle,
            CAST(SUM(total_executions) AS bigint) AS total_executions,
            CAST(SUM(total_cpu_us) AS bigint) AS total_cpu_us,
            CAST(SUM(total_elapsed_us) AS bigint) AS total_elapsed_us,
            CAST(SUM(total_reads) AS bigint) AS total_reads,
            CAST(SUM(total_writes) AS bigint) AS total_writes,
            CAST(SUM(total_physical_reads) AS bigint) AS total_physical_reads,
            CAST(SUM(total_spills) AS bigint) AS total_spills,
            MIN(min_worker_time) AS min_worker_time,
            MAX(max_worker_time) AS max_worker_time,
            MIN(min_elapsed_time) AS min_elapsed_time,
            MAX(max_elapsed_time) AS max_elapsed_time,
            MAX(last_execution_time) AS last_execution_time,
            MAX(cached_time) AS cached_time,
            MIN(min_logical_reads) AS min_logical_reads,
            MAX(max_logical_reads) AS max_logical_reads,
            MIN(min_physical_reads) AS min_physical_reads,
            MAX(max_physical_reads) AS max_physical_reads,
            MIN(min_logical_writes) AS min_logical_writes,
            MAX(max_logical_writes) AS max_logical_writes,
            MIN(min_spills) AS min_spills,
            MAX(max_spills) AS max_spills
        FROM (
            $OLDER$
            $KEYED$
            UNION ALL
            SELECT s.*, w.win_rank
            FROM winners AS w
            CROSS JOIN LATERAL (
                SELECT
                    database_name,
                    schema_name,
                    object_name,
                    object_type,
                    {TopProceduresWideAggregates}
                FROM procedure_stats
                WHERE server_id = $1
                AND   database_name IS NULL
                AND   schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND   object_name IS NOT DISTINCT FROM w.win_object_name
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   collection_time >= $9
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
                AND   {TimescaleSupport.IntervalHonestSourceFilter}
                GROUP BY database_name, schema_name, object_name, object_type
            ) AS s
            WHERE w.win_database_name IS NULL
            UNION ALL
            SELECT s.*, w.win_rank
            FROM winners AS w
            CROSS JOIN LATERAL (
                SELECT
                    database_name,
                    schema_name,
                    object_name,
                    object_type,
                    {TopProceduresWideAggregates}
                FROM procedure_stats
                WHERE server_id = $1
                AND   database_name = w.win_database_name
                AND   ({DurationTrendRouting.ProcedureFullNameSql}) IS NULL
                AND   object_name IS NULL
                AND   schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   collection_time >= $9
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
                AND   {TimescaleSupport.IntervalHonestSourceFilter}
                GROUP BY database_name, schema_name, object_name, object_type
            ) AS s
            WHERE w.win_database_name IS NOT NULL
            AND   w.win_object_name IS NULL
        ) AS u
        GROUP BY database_name, schema_name, object_name, object_type
        ORDER BY MIN(win_rank), database_name, schema_name, object_name, object_type
        """;

    /// <summary>The later hours' arm for winners with a database and an object name: one index seek per winner.</summary>
    private const string TopProceduresMidKeyedSeekArmSql = $"""
            SELECT s.*, w.win_rank
            FROM winners AS w
            CROSS JOIN LATERAL (
                SELECT
                    database_name,
                    schema_name,
                    object_name,
                    object_type,
                    {TopProceduresWideAggregates}
                FROM procedure_stats
                WHERE server_id = $1
                AND   database_name = w.win_database_name
                {MidSeekNameMatch}
                AND   schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND   object_name = w.win_object_name
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   collection_time >= $9
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
                AND   {TimescaleSupport.IntervalHonestSourceFilter}
                GROUP BY database_name, schema_name, object_name, object_type
            ) AS s
            WHERE w.win_database_name IS NOT NULL
            AND   w.win_object_name IS NOT NULL
        """;

    /// <summary>
    /// #14244: <see cref="TopProceduresMidKeyedSeekArmSql"/>'s rows from one read of the name index for all winners ($11, their full names), which
    /// fetches each table page once. The join takes out a name that is a winner in another database only.
    /// </summary>
    private const string TopProceduresMidKeyedOneReadArmSql = $"""
            SELECT
                database_name,
                schema_name,
                object_name,
                object_type,
                {TopProceduresWideAggregates},
                MIN(w.win_rank) AS win_rank
            FROM procedure_stats
            JOIN winners AS w
                ON  database_name = w.win_database_name
                AND object_name = w.win_object_name
                AND schema_name IS NOT DISTINCT FROM w.win_schema_name
            WHERE server_id = $1
            AND   database_name = ANY($4::text[])
            AND   ({DurationTrendRouting.ProcedureFullNameSql}) = ANY($11::text[])
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time >= $9
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            GROUP BY database_name, schema_name, object_name, object_type
        """;

    /// <summary>#14244: from this many winners on, their seeks fetch the same table pages often enough that one read for all of them is faster.</summary>
    internal const int OneReadWinners = 100;

    /// <summary>#14024: <see cref="TopProceduresMidSeekWideSql"/> with the older hours' arm for named winners, and a second one only when a winner has no name:
    /// that arm has to read every batch. <paramref name="oneRead"/> takes the later hours in one read (#14244).</summary>
    internal static string BuildProceduresMidSeekWideSql(bool hasUnnamedWinner, bool oneRead = false) =>
        TopProceduresMidSeekWideSql.Replace(
            "$OLDER$",
            TopProceduresMidOlderArmSql.Replace("$NAMED$", "object_name = ANY($10::text[])", StringComparison.Ordinal)
            + (hasUnnamedWinner ? "\n" + TopProceduresMidOlderArmSql.Replace("$NAMED$", "object_name IS NULL", StringComparison.Ordinal) : ""),
            StringComparison.Ordinal)
        .Replace("$KEYED$", oneRead ? TopProceduresMidKeyedOneReadArmSql : TopProceduresMidKeyedSeekArmSql, StringComparison.Ordinal);

    /// <summary>
    /// #9280: the time from which <c>procedure_stats</c> rows are surely in uncompressed chunks: the compression policy's delay
    /// (<see cref="TimescaleSupport.CompressAfterFor"/>) before <paramref name="nowUtc"/>. A row at or after it has a B-tree to seek.
    /// </summary>
    internal static DateTime SeekBoundary(DateTime nowUtc) =>
        DateTime.SpecifyKind(nowUtc.AddDays(-TimescaleSupport.CompressAfterDays).AddHours(-TimescaleSupport.HeavyOffsetHoursFor("procedure_stats")), DateTimeKind.Unspecified);

    /// <summary>The FROM-clause placeholder <see cref="TopProceduresHourlySql"/> carries — replaced with
    /// <see cref="RollupCoverage.StitchedRelationSql"/>'s answer at call time. Never hardcode
    /// <c>procedure_stats_interval_hourly</c> or <c>procedure_stats_hourly</c> in its place; see
    /// <see cref="GetTopProceduresByCpuHourlyAsync"/>.</summary>
    public const string TopProceduresHourlyFromPlaceholder = "$FROM$";

    /// <summary>#5329: the placeholder <see cref="TopProceduresHourlySql"/> carries for the three reads/writes sums, the
    /// twin of <see cref="TopQueriesHourlyIoSumsPlaceholder"/>: <see cref="TopRankings.HourlyIoSums"/> on
    /// <c>procedure_stats_io_hourly</c>, <see cref="TopRankings.HourlyNoIoSums"/> (typed NULLs) on the stitched shape.</summary>
    public const string TopProceduresHourlyIoSumsPlaceholder = "$IOSUMS$";

    /// <summary>
    /// Hourly-tier twin of <see cref="TopProceduresSql"/> (#4231) over the <see cref="RollupCoverage.StitchedRelationSql"/> rollups.
    /// The rollup has no <c>object_type</c> (the tool's <c>precision_note</c> says so), <c>sql_handle</c> or <c>plan_handle</c>.
    /// $1 server_id, $2/$3 window (naive UTC, $3 exclusive), $4 top, $5 database filter (NULL = all), $6 databases to leave out
    /// (NULL = none, #5633), $7 the ceiling if any. <c>$FROM$</c> is the stitched relation. <c>$IOSUMS$</c> (#5329) is the three
    /// reads/writes sums on <c>procedure_stats_io_hourly</c>, or typed NULLs on the stitched relation.
    /// </summary>
    public const string TopProceduresHourlySql = """
        WITH ranked AS (
            SELECT
                database_name,
                schema_name,
                object_name,
                CAST(SUM(execution_count_sum) AS bigint) AS total_executions,
                CAST(SUM(worker_time_sum) AS bigint) AS total_cpu_us,
                CAST(SUM(elapsed_time_sum) AS bigint) AS total_elapsed_us,
                $IOSUMS$,
                $RANK$ AS rank_metric,
                SUM(worker_time_sum) AS rank_cpu
            FROM $FROM$
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3$CEIL$
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            GROUP BY database_name, schema_name, object_name
            HAVING (SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0)
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, database_name, schema_name, object_name
            LIMIT $4
        )
        SELECT
            r.database_name,
            r.schema_name,
            r.object_name,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_logical_reads,
            r.total_physical_reads,
            r.total_logical_writes
        FROM ranked AS r
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.schema_name, r.object_name
        """;

    /// <summary>
    /// #4231 stage 3b: which tier <see cref="GetTopProceduresByCpuRoutedAsync"/> actually read —
    /// <see cref="RetentionTier.Raw"/> or <see cref="RetentionTier.Hourly"/> (Daily is clamped to Hourly);
    /// the MCP tool's <c>tier_used</c> comes from here.</summary>
    public sealed record TopProceduresReadResult(
        List<TopProcedureRow> Rows, RetentionTier Tier, DateTime? HourlyFirstBucket = null, DateTime? HourlyCeiling = null, bool RawForced = false,
        string? RetentionNotice = null, bool IoRoute = false)
    {
        /// <summary>#9147: true when the raw-tier page was served by the hourly mid statement, false when the raw statement served it
        /// (no mid planned, a hole in the mid, or a winner with two object types). Internal: a test reads it, and neither the MCP tool
        /// nor the web mirror carries it in a reply.</summary>
        internal bool ServedByHourlyMid { get; init; }

        /// <summary>#11775: true when the hourly-tier page took the whole days of its window from the io daily rollup. Internal: a test reads it, and
        /// neither the MCP tool nor the web mirror carries it in a reply.</summary>
        internal bool ServedByDailyMid { get; init; }
    }

    public static Task<List<TopProcedureRow>> GetTopProceduresByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopProceduresByCpuAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopProceduresByCpuAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,TopRanking,CancellationToken)"/>
    /// over a SET of databases (<see cref="DatabaseFilter.All"/> is every database).</summary>
    public static async Task<List<TopProcedureRow>> GetTopProceduresByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default)
    {
        var result = await GetTopProceduresByCpuRoutedAsync(postgres, serverId, startUtc, endUtc, top, databases, ranking, cancellationToken);
        return result.Rows;
    }

    /// <summary>
    /// #4231 stage 3b: <see cref="GetTopProceduresByCpuAsync"/>'s routed form, exposing the tier it read so a caller can disclose it.
    /// Tier is decided over the legacy pair's coverage (<see cref="RollupCoverage.For"/>) and Daily is clamped to Hourly (#4231).
    /// </summary>
    public static Task<TopProceduresReadResult> GetTopProceduresByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopProceduresByCpuRoutedAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopProceduresByCpuRoutedAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,TopRanking,CancellationToken)"/>
    /// over a SET of databases. The list predicate is in the raw statement and in the hourly one (one pass each). #13236:
    /// <paramref name="keys"/> keeps the ranking to those pairs of database and full name, and takes no part in the choice of the tier. Its rows
    /// hold names, executions, CPU and elapsed time only.</summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<TopProceduresReadResult> GetTopProceduresByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default, QueryTagFilter? tags = null, TopKeyFilter? keys = null)
    {
    #pragma warning restore CA1068
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, startUtc, rollups.ProcedureGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView));
        if (tier == RetentionTier.Daily)
        {
            tier = RetentionTier.Hourly;
        }

        /* #5329: procedure_stats_hourly keeps no logical reads (#5226), but collect.procedure_stats_io_hourly keeps them
           beside every column the interval sibling has. The same route table as the queries read
           (TopRankings.ChooseHourlyRoute): when its floor reaches the window's start EVERY ranking reads it, and the rows
           carry reads, physical reads and writes; otherwise a reads ranking reads raw, or a partial io rollup that
           reaches further back than raw does; any other ranking keeps today's stitched route untouched. A store without
           io, or with it empty, answers a null floor, which never covers. RawForced says a reads ranking was sent to raw. */
        var rawForced = false;
        var ioRoute = false;
        if (tier == RetentionTier.Hourly)
        {
            switch (ChooseProceduresHourlyRoute(rollups, coverage, ranking, startUtc))
            {
                case HourlyRoute.Io:
                    ioRoute = true;
                    break;
                case HourlyRoute.Raw:
                    tier = RetentionTier.Raw;
                    rawForced = true;
                    break;
            }
        }

        /* #5226: the raw route's retention notice for a reads ranking, as on the queries read. Null when the rows come
           from the io rollup (#5329): its own partial window is disclosed by the hourly effective_start and
           HourlyWindowEdges.Note instead. */
        var retentionNotice = ranking != TopRanking.Reads || ioRoute
            ? null
            : ComposeStoreAvailability.BuildRetentionNotice("procedure_stats", ComposeRoute.Raw, startUtc, DateTime.UtcNow, rollups, coverage);

        if (tier == RetentionTier.Hourly)
        {
            var ceiling = HourlyEndCeiling(coverage, TopProceduresHourlyRelation(coverage, ioRoute, startUtc), startUtc);
            var (hourlyRows, firstBucket, dailyMid) = await GetTopProceduresByCpuHourlyAsync(postgres, coverage, serverId, startUtc, endUtc, top, databases, ceiling, ranking, ioRoute, tags, keys, cancellationToken);
            firstBucket = await CountedFirstBucketAsync(postgres, coverage, ioRoute ? TimescaleSupport.ProcedureStatsIoHourlyView : TimescaleSupport.ProcedureStatsHourlyView, ioRoute, serverId, startUtc, endUtc, firstBucket, ceiling, cancellationToken);
            return new TopProceduresReadResult(hourlyRows, RetentionTier.Hourly, firstBucket, ceiling, IoRoute: ioRoute) { ServedByDailyMid = dailyMid };
        }

        /* #9147: a raw window whose whole hours the interval-honest hourly rollup has settled ranks those hours from the rollup
           and reads raw only for the edges, then builds the winners' rows from raw as before. The totals are the raw totals:
           the rollup sums the same deltas under the same interval filter. A winner that holds two object types (the rollup ranks
           without object_type) reads the raw statement instead, so the page is the raw page. */
        var mid = tier == RetentionTier.Raw ? PlanProceduresHourlyMid(rollups, coverage, ranking, startUtc, endUtc) : null;

        /* The two detail timestamps are stored on the monitored server's own clock; they are converted to naive
           UTC per row through the server's clock, as every other server-local column on the MCP surface is. */
        ServerClock clock;
        List<TopProcedureRow>? midRows = null;
        if (mid is null)
        {
            clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        }
        else
        {
            (clock, midRows) = await ReadProceduresMidBesideHoleCheckAsync(postgres, serverId, startUtc, endUtc, top, databases, ranking, mid, tags, keys, cancellationToken);
        }

        if (midRows is not null && midRows.Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName)).Distinct().Count() == midRows.Count)
        {
            return new TopProceduresReadResult(midRows, RetentionTier.Raw, RawForced: rawForced, RetentionNotice: retentionNotice) { ServedByHourlyMid = true };
        }

        var rawSql = keys is null ? TopProceduresSql : TopProceduresSql.Replace(TopProceduresWideAggregates, TopProceduresKeyedAggregates, StringComparison.Ordinal);
        var rows = await ReadTopProcedureRowsAsync(
            postgres, QueryTagReadJoin.Apply(TopKeyFilter.Mark(TopRankings.Apply(rawSql, ranking, hourly: false), keys, TopKeyFilter.Anchor.ProcedureRank), serverId, tags),
            serverId, startUtc, endUtc, top, databases, mid: null, clock, cancellationToken, keys: keys);
        return new TopProceduresReadResult(rows, RetentionTier.Raw, RawForced: rawForced, RetentionNotice: retentionNotice);
    }

    /// <summary>
    /// #11988: the mid route's reads with the hole check beside them. The check starts first and is awaited last. A hole cancels the
    /// mid statement, waits for it to end and returns null rows so the caller reads raw. A fault in the check, the clock read or the
    /// name index probe surfaces, and every task started here has ended on every exit.
    /// </summary>
    private static async Task<(ServerClock Clock, List<TopProcedureRow>? MidRows)> ReadProceduresMidBesideHoleCheckAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases, TopRanking ranking,
        HourlyMid mid, QueryTagFilter? tags, TopKeyFilter? keys, CancellationToken cancellationToken)
    {
        using var scope = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var midScope = CancellationTokenSource.CreateLinkedTokenSource(scope.Token);
        var holeCheck = ProceduresMidHasNoHoleAsync(postgres, serverId, mid, scope.Token);
        Task<ServerClock>? clockRead = null;
        Task<(string Sql, DateTime? SeekFrom)>? probe = null;
        Task<List<TopProcedureRow>>? midRead = null;
        try
        {
            clockRead = DarlingServerClockReader.ReadAsync(postgres, serverId, scope.Token);
            probe = keys is null
                ? ChooseProceduresMidSqlAsync(postgres, ranking, mid, DateTime.UtcNow, scope.Token)
                : Task.FromResult<(string, DateTime?)>((ApplyMid(TopProceduresMidKeyedSql, ranking, mid), null));
            await Task.WhenAll(clockRead, probe);
            var clock = await clockRead;
            var (chosenSql, seekFrom) = await probe;

            var midSql = QueryTagReadJoin.Apply(TopKeyFilter.Mark(chosenSql, keys, TopKeyFilter.Anchor.ProcedureRank), serverId, tags);
            /* #14007: the seek reads each winner's raw rows off scattered heap pages, and a bitmap scan reads those ahead where an index scan waits
               for each one. A tag filter joins more tables, so it keeps the planner's choice. */
            midRead = ReadTopProcedureRowsAsync(
                postgres, midSql, serverId, startUtc, endUtc, top, databases, mid, clock, midScope.Token, seekFrom, keys,
                prefetchHeap: tags is not { Active: true });
            if (await holeCheck)
            {
                return (clock, await midRead);
            }

            await midScope.CancelAsync();
            await EndQuietlyAsync(midRead);
            return (clock, null);
        }
        catch
        {
            await scope.CancelAsync();
            await EndQuietlyAsync(holeCheck);
            await EndQuietlyAsync(clockRead);
            await EndQuietlyAsync(probe);
            await EndQuietlyAsync(midRead);
            throw;
        }
    }

    /// <summary>#11988: waits for a started task to end and drops its outcome, so a task whose result is not used is never left running or unobserved.</summary>
    private static async Task EndQuietlyAsync(Task? task)
    {
        if (task is null)
        {
            return;
        }

        try
        {
            await task;
        }
#pragma warning disable CA1031 // the outcome of a task that is being abandoned is not the answer: the caller's own exception or the raw read answers
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>The FROM-item placeholder of <see cref="TopProceduresMidWinnersSql"/>.</summary>
    internal const string HourlyMidRelationPlaceholder = "$HOURLY$";

    /// <summary>#9147: the mid route's statement: <see cref="TopProceduresMidWinnersSql"/> over the mid's relation, then the raw
    /// wide pass matched on (database, schema, object), the key the rollup ranks. With <paramref name="seek"/> it returns the winners' names alone,
    /// for <see cref="BuildProceduresMidSeekWideSql"/> (#14024). The query tag token is still in it.</summary>
    internal static string BuildProceduresMidSql(TopRanking ranking, HourlyMid mid, bool seek = false) =>
        ApplyMid(TopProceduresMidWinnersSql, ranking, mid)
        + "\n" + (seek ? TopProceduresMidWinnerNamesSql : TopProceduresWideSql.Replace(MidObjectTypeMatch, "", StringComparison.Ordinal));

    private static string ApplyMid(string sql, TopRanking ranking, HourlyMid mid) =>
        TopRankings.Apply(sql, ranking, hourly: true).Replace(HourlyMidRelationPlaceholder, mid.Relation, StringComparison.Ordinal);

    /// <summary>#9280: the mid route's statement for this store, and the boundary the wide pass binds at $9 (null for the one-statement form, which has no $9): the winners'
    /// names for the per-winner seek when <see cref="ProcedureStatsNameIndex"/> is present and valid, the one-statement wide pass when it is not (a store whose
    /// start has not built it yet, or a probe that failed).</summary>
    internal static async Task<(string Sql, DateTime? SeekFrom)> ChooseProceduresMidSqlAsync(
        NpgsqlDataSource postgres, TopRanking ranking, HourlyMid mid, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var seek = await ProcedureStatsNameIndex.IsPresentAsync(postgres, cancellationToken);
        return (BuildProceduresMidSql(ranking, mid, seek), seek ? SeekBoundary(nowUtc) : null);
    }

    /// <summary>#9147: the whole hours <c>[MidStart, MidEnd)</c> a raw top-procedures read takes from <c>Relation</c>.</summary>
    internal sealed record HourlyMid(string Relation, string View, DateTime MidStart, DateTime MidEnd);

    /// <summary>
    /// #9147: the rollup mid of a raw top-procedures window (whole hours after <paramref name="startUtc"/>, ending by both
    /// <paramref name="endUtc"/> and the materialization ceiling), or null to read raw alone. Only the interval-honest successor
    /// or its io hourly sibling where that reaches as far back (<see cref="RollupCoverage.IoHourlyFor"/>, #10226, #12292) serves it.
    /// The legacy rollup keeps first-collection rows raw leaves out, so naming it, or a successor floor after the mid's start,
    /// reads raw. The rollup has no reads column, so a reads ranking reads raw.
    /// </summary>
    internal static HourlyMid? PlanProceduresHourlyMid(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc, DateTime endUtc)
    {
        const string interval = TimescaleSupport.ProcedureStatsIntervalHourlyView;
        if (ranking == TopRanking.Reads || !rollups.ProcedureGrainIntervalHourly)
        {
            return null;
        }

        var midStart = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);

        /* #10226: the io hourly holds the same buckets and the same columns as the interval view, so the mid reads it where it reaches as far
           back into the mid as the interval view does. Its floor, its ceiling and its hole scan are its own. */
        var view = coverage.IoHourlyFor(interval, midStart);
        if (coverage.FloorOf(view) is not DateTime floor || coverage.CeilingOf(view) is not DateTime ceiling)
        {
            return null;
        }

        /* #10226: a mid on the frozen interval hourly ends at the freeze while its io hourly holds the hours after it, so raw reads the window alone
           rather than a mid that stops at the freeze. */
        if (coverage.FrozenBehindIo(view))
        {
            return null;
        }

        var limit = endUtc < ceiling ? endUtc : ceiling;
        var midEnd = new DateTime(limit.Year, limit.Month, limit.Day, limit.Hour, 0, 0, DateTimeKind.Unspecified);
        if (floor > midStart || midEnd - midStart < MinHourlyMid)
        {
            return null;
        }

        /* #12292: the stitch names the one relation the mid reads: the interval hourly alone, or the io hourly alone, which the stitch names where the
           interval hourly never filled. A stitch that names the legacy hourly or a second relation reads raw. */
        var arms = coverage.StitchedArmsOf(TimescaleSupport.ProcedureStatsHourlyView, RollupCoverage.StitchTier.Hourly, midStart);
        return arms.Count == 1
            && (string.Equals(arms[0].Relation, interval, StringComparison.Ordinal) || string.Equals(arms[0].Relation, view, StringComparison.Ordinal))
            ? new HourlyMid($"collect.{view} AS f", view, midStart, midEnd)
            : null;
    }

    /// <summary>#9147: true when every whole hour of the mid where raw holds rows of this server has rollup rows of this server. A hole
    /// (a refresh that never ran over an hour raw holds, or a materialization lost for this server) would drop that hour's work, so
    /// the read takes raw instead. #10563: the check is bound to the server the read ranks (<see cref="TimescaleSupport.ServerHoleFreeThroughAsync"/>):
    /// the store-wide scan reads every server's rows of each hour through the (server_id, collection_time) index.</summary>
    private static async Task<bool> ProceduresMidHasNoHoleAsync(NpgsqlDataSource postgres, int serverId, HourlyMid mid, CancellationToken cancellationToken)
    {
        var targets = TimescaleSupport.RollupCoverageProbeTargets.Where(t => string.Equals(t.View, mid.View, StringComparison.Ordinal)).ToArray();
        if (targets.Length != 1)
        {
            return false;
        }

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await TimescaleSupport.ServerHoleFreeThroughAsync(
            connection, targets[0], ("collect", mid.View), serverId, mid.MidStart, mid.MidEnd, cancellationToken);
    }

    /// <summary>Runs a top-procedures statement (<see cref="TopProceduresSql"/>, or the mid route's) and reads its rows. The mid's
    /// two hours bind at $7 and $8. With <paramref name="seekFrom"/> the statement names the winners, and the wide pass over them follows in the same
    /// snapshot, so a batch stored between the two cannot reorder the page, and within the one read deadline (#14024).</summary>
    private static async Task<List<TopProcedureRow>> ReadTopProcedureRowsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        HourlyMid? mid, ServerClock clock, CancellationToken cancellationToken, DateTime? seekFrom = null, TopKeyFilter? keys = null,
        bool prefetchHeap = false)
    {
        var elapsed = Stopwatch.StartNew();
        await using var scope = seekFrom is null
            ? null
            : await CollectionHealthRollupSupport.OpenSnapshotReadAsync(postgres, prefetchHeap, McpCommandDeadlines.ReadSeconds, cancellationToken);
        await using var command = scope?.CreateCommand(sql) ?? postgres.CreateCommand(sql);
        command.CommandTimeout = ReadSecondsLeft(elapsed.Elapsed);
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        command.Parameters.Add(databases.ExcludeParameter());
        if (mid is not null)
        {
            AddTimestamp(command, mid.MidStart);
            AddTimestamp(command, mid.MidEnd);
        }

        if (seekFrom is { } boundary)
        {
            var winners = await ReadMidWinnersAsync(command, cancellationToken);
            if (winners.Count == 0)
            {
                return [];
            }

            var wideSql = BuildProceduresMidSeekWideSql(winners.Any(w => w.Object is null), oneRead: winners.Count >= OneReadWinners);
            await using var wide = scope?.CreateCommand(wideSql) ?? postgres.CreateCommand(wideSql);
            wide.CommandTimeout = ReadSecondsLeft(elapsed.Elapsed);
            BindProceduresMidSeek(wide, serverId, startUtc, endUtc, databases, boundary, winners);
            return await ReadTopProcedureRowsAsync(wide, clock, keyed: false, cancellationToken);
        }

        keys?.Bind(command);
        return await ReadTopProcedureRowsAsync(command, clock, keyed: keys is not null, cancellationToken);
    }

    /// <summary>#14024: the whole seconds the next statement of a read may take after <paramref name="elapsed"/>. A read with none left ends as a timeout.</summary>
    internal static int ReadSecondsLeft(TimeSpan elapsed)
    {
        var left = McpCommandDeadlines.ReadSeconds - (int)elapsed.TotalSeconds;
        return left > 0 ? left : throw new TimeoutException($"The read ran past its {McpCommandDeadlines.ReadSeconds} s deadline.");
    }

    /// <summary>#14024: the names the winners' statement returns, in page order.</summary>
    internal static async Task<List<(string? Database, string? Schema, string? Object)>> ReadMidWinnersAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var winners = new List<(string? Database, string? Schema, string? Object)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            winners.Add((
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2)));
        }

        return winners;
    }

    /// <summary>#14024: binds <see cref="BuildProceduresMidSeekWideSql"/>.</summary>
    internal static void BindProceduresMidSeek(
        NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, DateTime seekFrom,
        IReadOnlyList<(string? Database, string? Schema, string? Object)> winners)
    {
        AddWindow(command, serverId, startUtc, endUtc);
        AddNames(winners.Select(w => w.Database));
        AddDatabases(command, databases);
        command.Parameters.Add(databases.ExcludeParameter());
        AddNames(winners.Select(w => w.Schema));
        AddNames(winners.Select(w => w.Object));
        AddTimestamp(command, seekFrom);
        AddNames(winners.Select(w => w.Object).Where(name => name is not null).Distinct(StringComparer.Ordinal));
        AddNames(winners.Where(w => w.Object is not null).Select(w => string.IsNullOrEmpty(w.Schema) ? w.Object : w.Schema + "." + w.Object)
            .Distinct(StringComparer.Ordinal));

        void AddNames(IEnumerable<string?> names) =>
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names.ToArray() });
    }

    private static async Task<List<TopProcedureRow>> ReadTopProcedureRowsAsync(NpgsqlCommand command, ServerClock clock, bool keyed, CancellationToken cancellationToken)
    {
        var rows = new List<TopProcedureRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (keyed)
            {
                rows.Add(new TopProcedureRow(
                    DatabaseName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                    SchemaName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                    ObjectName: reader.IsDBNull(2) ? "" : reader.GetString(2),
                    ObjectType: "", SqlHandle: "", PlanHandle: "",
                    TotalExecutions: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    TotalCpuUs: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    TotalElapsedUs: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                    TotalLogicalReads: 0, TotalLogicalWrites: 0, TotalPhysicalReads: 0, TotalSpills: 0,
                    MinCpuUs: 0, MaxCpuUs: 0, MinElapsedUs: 0, MaxElapsedUs: 0));
                continue;
            }

            rows.Add(new TopProcedureRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? "" : reader.GetString(4),
                reader.IsDBNull(5) ? "" : reader.GetString(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                ReadTopProcedureDetail(reader, 17, clock)));
        }

        return rows;
    }

    /// <summary>The detail columns of <see cref="TopProceduresSql"/>, ten consecutive fields from
    /// <paramref name="first"/>: two timestamps (converted to naive UTC through <paramref name="clock"/>) and eight
    /// integer extremes.</summary>
    private static TopProcedureDetail ReadTopProcedureDetail(NpgsqlDataReader reader, int first, ServerClock clock)
    {
        DateTime? Time(int i) => DarlingServerClockReader.ToUtc(clock, reader, first + i);
        long? Long(int i) => reader.IsDBNull(first + i) ? null : Convert.ToInt64(reader.GetValue(first + i), CultureInfo.InvariantCulture);
        return new TopProcedureDetail(
            Time(0), Time(1),
            Long(2), Long(3), Long(4), Long(5), Long(6), Long(7), Long(8), Long(9));
    }

    /// <summary>
    /// The hourly-rollup arm of <see cref="GetTopProceduresByCpuRoutedAsync"/> (#4231). The FROM clause comes only from
    /// <see cref="RollupCoverage.StitchedRelationSql"/>. The rollup has no <c>ObjectType</c>, <c>SqlHandle</c>, <c>PlanHandle</c> or
    /// min/max columns, so rows carry empty or zero there (I/O sums come from the io route, #5329) and the tool reports null with a
    /// <c>precision_note</c>. The first-bucket probe runs concurrently over the same FROM clause.
    /// </summary>
    private static async Task<(List<TopProcedureRow> Rows, DateTime? FirstBucket, bool DailyMid)> GetTopProceduresByCpuHourlyAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc,
        int top, DatabaseFilter databases, DateTime? ceiling, TopRanking ranking, bool io, QueryTagFilter? tags, TopKeyFilter? keys, CancellationToken cancellationToken)
    {
        /* #5329: the io route names collect.procedure_stats_io_hourly itself (one relation, no successor, no stitch) and
           selects the three sums; every other read splices the stitched relation as before and projects typed NULLs.
           #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io
           hourly reaches as far back into it (TopProceduresHourlyRelation); its columns stay the stitched shape's. */
        var relation = TopProceduresHourlyRelation(coverage, io, startUtc);
        /* #10226: the io route reads the io hourly alone, the way the queries arm does: a stitch below its floor reads the frozen interval
           hourly, which has no I/O sums. */
        var fromClause = io
            ? $"collect.{relation} AS f"
            : coverage.StitchedRelationSql(relation, "f", startUtc, RollupCoverage.StitchTier.Hourly);

        /* #11775: a read that names the io hourly as one relation takes the whole days of its window from the io daily, and the hourly buckets
           outside them from the io hourly. The window, the ceiling, the first bucket and the tier are the hourly read's own. */
        var dailyMid = await ProceduresIoDailyMid.ChooseAsync(postgres, coverage, serverId, startUtc, endUtc, ceiling, fromClause, cancellationToken);
        if (dailyMid is not null)
        {
            fromClause = ProceduresIoDailyMid.FromSql(ProceduresIoDailyMid.FromOrdinal(ceiling));
        }

        var sql = TopRankings.Apply(TopProceduresHourlySql, ranking, hourly: true, io: io)
            .Replace(TopProceduresHourlyFromPlaceholder, fromClause, StringComparison.Ordinal)
            .Replace(TopProceduresHourlyIoSumsPlaceholder, io ? TopRankings.HourlyIoSums : TopRankings.HourlyNoIoSums, StringComparison.Ordinal)
            .Replace(CeilingPlaceholder, ceiling is null ? "" : CeilingClause(7), StringComparison.Ordinal);
        sql = QueryTagReadJoin.Apply(TopKeyFilter.Mark(sql, keys, TopKeyFilter.Anchor.ProcedureRank), serverId, tags);

        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            postgres, relation,
            serverId, startUtc, endUtc, ceiling, McpCommandDeadlines.ReadSeconds, cancellationToken, alone: io);
        var rows = new List<TopProcedureRow>();
        try
        {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        command.Parameters.Add(databases.ExcludeParameter());
        if (ceiling is not null)
        {
            AddTimestamp(command, ceiling.Value);
        }

        if (dailyMid is not null)
        {
            AddTimestamp(command, dailyMid.From);
            AddTimestamp(command, dailyMid.To);
        }

        keys?.Bind(command);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TopProcedureRow(
                DatabaseName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                ObjectName: reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #4231 stage 3b: the rollup has no object_type column. */
                ObjectType: "",
                SqlHandle: "", PlanHandle: "",
                TotalExecutions: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                TotalCpuUs: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalElapsedUs: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                /* zero on the stitched shape (typed NULLs), the sums on the io route (#5329). */
                TotalLogicalReads: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                TotalLogicalWrites: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                TotalPhysicalReads: reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                TotalSpills: 0,
                MinCpuUs: 0, MaxCpuUs: 0, MinElapsedUs: 0, MaxElapsedUs: 0));
        }
        }
        catch
        {
            await ObserveAsync(firstBucketTask);
            throw;
        }

        return (rows, await firstBucketTask, dailyMid is not null);
    }
}
