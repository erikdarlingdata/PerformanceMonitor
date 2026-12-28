/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the PostgreSQL statement store (<c>pg_statement_stats</c>) — the top-queries surface for an
/// Aurora target.
/// </summary>
public static class DarlingPgStatementReader
{
    /// <summary>
    /// One row per query shape over the window. <c>QueryId</c> is stable within a major version but NOT across one,
    /// so it is not a permanent identifier.
    /// </summary>
    public sealed record PgStatementRow(
        long QueryId,
        long DatabaseId,
        long Calls,
        long TotalExecTimeMs,
        long RowsReturned,
        double MaxExecTimeMs,
        long SharedBlocksHit,
        long SharedBlocksRead,
        /* Nullable from #2625 on: these three come only from aurora_stat_statements(). On a self-hosted
           target the collector writes NULL, and 0 here would be a claim ABOUT AURORA made about a server
           that is not Aurora — "the storage volume served no reads" rather than "there is no storage
           volume". The read preserves the distinction end to end; the JSON emits null. */
        long? StorageBlocksRead,
        long? OrcacheBlocksHit,
        long TempBlocksRead,
        long TempBlocksWritten,
        /* Nullable from #6836 on: NULL when the target's pg_stat_statements has no WAL counters (before 1.8). Also NULL from #12244 on when
           no statement of the window carries a WAL figure above zero, which is how a server that accounts no WAL per statement reads. */
        long? WalBytes,
        long? MaxPeakMemBytes,
        /* #2219: the statement text, or null when none has been captured for this queryid yet. Null is the
           HONEST answer rather than a placeholder: text is refreshed hourly, so a statement first seen minutes
           ago genuinely has none, and after a major-version upgrade re-keys queryid the new ids have none until
           the next refresh. Distinguishing "not captured yet" from "" is what stops a caller reading an empty
           string as the query. */
        string? QueryText = null,
        /* #7567: true when every user entry that fed this row is one of the monitoring service's own (its collectors' reads,
           the wait sampler's sleep): the entry's (user_id, database_id) is in the list the hourly text fetch stored for the
           queryid (PgOwnStatement). Per ENTRY, so the application's statement under another login is false even when it
           shares the queryid. False for a statement whose text has not been read yet. */
        bool IsServiceStatement = false,
        /* #7731: the database's name, or null when no snapshot in the window carried one (rows stored before V249). The reply and the grids then
           say "database <id>"; the null is kept here so a caller never mistakes the placeholder for a real name. */
        string? DatabaseName = null,
        /* #12054: the window's JIT compile time (generation, inlining, optimization and emission, milliseconds, summed, never deform: PostgreSQL 17 counts deform inside generation) and the functions it compiled.
           NULL when no sample in the window reported them: pg_stat_statements before 1.10 (PostgreSQL 14 and older) has no JIT columns, and NULL is not
           zero, which would say the statement never compiled. Zero when the source reported them and the window holds no interval. */
        double? JitTimeMs = null,
        long? JitFunctions = null,
        /* #12054: the standard deviation of execution time over the WINDOW's calls, pooled over every entry of the statement (user, toplevel), and the
           window's mean it is read against (the same calls' total over their count). pg_stat_statements' stddev is the population one, so
           calls x (stddev^2 + mean^2) adds and subtracts like a sum: the window's sum of squares is differenced like the other counters and the
           spread rebuilt from it. NULL when no sample in the window carried a deviation (rows from before V369, pg_stat_statements before 1.8 has none). */
        double? StddevExecTimeMs = null,
        double? MeanExecTimeMs = null,
        /* #12054: the execution time (milliseconds) of the intervals the JIT time was differenced over, the denominator of the JIT share. Equals
           TotalExecTimeMs when every sample carried JIT figures, smaller when the window straddles V369 or an older build's rows. NULL with JitTimeMs. */
        long? JitMeasuredExecTimeMs = null,
        /* #12050: the first 16 bytes of the sha256 of the statement text, as a UUID string (PgStatementFingerprint), the key that matches across databases and servers where
           queryid does not. NULL when the text is not stored yet or the sensitive filter withheld it (a shared placeholder must not group). */
        string? StatementFingerprint = null,
        /* #12201: the statement's top sampled waits, filled by the Viewer's data service from the same read the tool's drill-down uses (#12055). Null from the
           reader itself: the read here does not touch the sampler, and null says "not read", never "no waits". */
        DarlingPgWaitSamplingReader.StatementTopWaits? TopWaits = null);

    /// <summary>
    /// One page of the top-queries read and its share denominator.
    /// <para><c>WindowTotalExecTimeMs</c> covers EVERY query shape in the window, not the page (#3541 A7), zero for an
    /// empty page.</para>
    /// <para><c>WindowReportsWal</c> (#12244): whether any shape in the window reports WAL above zero. False means the
    /// server accounts none per statement and every <c>WalBytes</c> is null. True when the page is empty or unread.</para>
    /// </summary>
    public sealed record PgTopQueriesPage(List<PgStatementRow> Rows, long WindowTotalExecTimeMs, bool WindowReportsWal = true);

    /// <summary>
    /// The row cap the unpaged read binds, the <c>50</c> the WPF Viewer's top-queries grid reads. The MCP tool binds the caller's
    /// own <c>limit</c> through <see cref="GetPgTopQueriesPageAsync"/>, because a tool that advertised a limit up to 1,000 and
    /// served 50 is the hidden-cap shape of #3541 A3.
    /// </summary>
    public const int PgTopQueriesGridRowCap = 50;

    /// <summary>
    /// The window's WAL figure as one aggregate over a series with <c>raw_wal_bytes</c> and <c>d_wal_bytes</c>. NULL
    /// when no sample had the column (pg_stat_statements before 1.8), 0 when one did with no interval: the delta
    /// cannot tell (<c>GREATEST(NULL - NULL, 0)</c> is 0). Shared by <see cref="PgTopQueriesSql"/> and
    /// <c>PgTargetDrillDownCollector</c> (#6836).
    /// <para>#12244: also NULL when <c>window_reports_wal</c> is false (Aurora keeps the columns at zero). Each
    /// statement's <c>wal_signal</c> CTE (<see cref="WalReportedRowSql"/>) sets it, over different scopes.</para>
    /// </summary>
    public const string WalBytesWindowSql =
        "CASE WHEN COUNT(raw_wal_bytes) = 0 OR NOT bool_or(window_reports_wal) THEN NULL ELSE CAST(coalesce(SUM(d_wal_bytes), 0) AS bigint) END";

    /// <summary>
    /// #12244: one stored row that carries a cumulative WAL figure above zero. Both statements that splice <see cref="WalBytesWindowSql"/>
    /// take <c>window_reports_wal</c> from it: top-queries as <c>bool_or</c> over every statement of the window, the drill-down
    /// as an <c>EXISTS</c> over every statement row of the server in the window.
    /// </summary>
    public const string WalReportedRowSql = "(coalesce(wal_bytes, 0) > 0 OR coalesce(wal_records, 0) > 0)";

    /// <summary>
    /// #7909: how far before a window's start the per-series seed lookup reaches for the baseline the first in-window sample is
    /// differenced against. One chunk interval, so the lookup never reads a series' whole history. A series idle for longer reads as
    /// one with no earlier row. <see cref="PgTopQueriesSql"/> and <c>PgTargetDrillDownCollector.PgTargetBadActorDetailSql</c>
    /// both splice this text so the two reads difference against the same row.
    /// </summary>
    public const string SeedLookbackSql = "INTERVAL '1 day'";

    /// <summary>
    /// #7567: whether a (queryid, database_id) group is the monitoring service's own statement: every differenced entry that carried
    /// time must have its <c>(user_id, database_id)</c> in the <c>own_entries</c> list the text fetch stored. Per entry, so the
    /// application's statement under another login is false.
    /// </summary>
    private const string IsServiceStatementSql =
        "coalesce(bool_and(coalesce(jsonb_contains(t.own_entries, "
        + "jsonb_build_array(jsonb_build_object('u', differenced.user_id, 'd', differenced.database_id))), false)) "
        + "FILTER (WHERE delta_total_exec_time_ms > 0), false)";

    /// <summary>
    /// Every counter is for the WINDOW, never lifetime. Time, calls and rows come from stored deltas. Block and WAL
    /// figures are differenced per series with <c>GREATEST(value - LAG(value), 0)</c>, which drops only a counter
    /// reset (#7909). The <c>seed</c> CTE gives each series' first sample its previous row, <c>delta_calls = calls</c>
    /// credits cumulatives, <c>delta_calls = 0</c> adds nothing (#7909).
    /// <para>LAG partitions on the full identity (queryid, database_id, user_id, toplevel), as deltas are keyed, then
    /// rolls up to (queryid, database_id). The high-water marks stay MAX.</para>
    /// <para><c>window_total_exec_time_ms</c> (#3541 A7, #10418) is <c>$7</c>, the rank statement's total over every
    /// passing shape before its cap.</para>
    /// <para>#8054: text is joined after ranking and cap. The text store's PK (server_id, queryid) cannot multiply
    /// rows.</para>
    /// <para>#13854: the keys come from a rank statement (<see cref="BuildRankSql"/>) as <c>$5</c>/<c>$6</c>. As values, not a
    /// CTE, they filter inside the scan of each chunk and the scan can run in parallel. The pair test keeps the exact keys,
    /// NULL <c>database_id</c> included. The seed match is plain equality, so a NULL <c>database_id</c> series has no seed row.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row cap, $5/$6 the kept keys as parallel arrays of queryid and
    /// database_id, $7 the window's total, $8 whether the window carries WAL.</para>
    /// </summary>
    private static string BuildFiguresSql(string rankedName, string rankedTail, string finalExtra, string fromRanked) => $"""
        /* #12244: the one-row flag WalBytesWindowSql reads. False when no statement of the window carries a WAL figure above zero, which is how a server that accounts none (Aurora) reads. */
        WITH wal_signal AS (
            SELECT $8::boolean AS window_reports_wal
        ),
        in_window AS (
            SELECT
                queryid,
                database_id,
                /* #7731: carried raw with its sample time, so the aggregate can take the newest non-null name. NULL on a row an older build stored. */
                database_name,
                collection_time,
                user_id,
                toplevel,
                calls,
                delta_calls,
                delta_total_exec_time_ms,
                delta_rows,
                max_exec_time_ms,
                max_exec_peakmem_bytes,
                shared_blks_hit,
                shared_blks_read,
                storage_blks_read,
                orcache_blks_hit,
                temp_blks_read,
                temp_blks_written,
                wal_bytes,
                /* #12054: the JIT times as one figure per sample, NULL when the source reports none (pg_stat_statements before 1.10). The stored time is generation, inlining, optimization and emission summed by the collector; the deform time is never added, because PostgreSQL 17 counts it inside generation. */
                jit_functions,
                jit_time_ms,
                /* #12054: the sum of squares of the entry's executions, calls x (stddev^2 + mean^2) over its life. NULL when the entry carries no deviation. */
                CAST(calls AS double precision) * (power(stddev_exec_time_ms, 2) + power(mean_exec_time_ms, 2)) AS sum_sq_exec_time
            FROM pg_statement_stats AS p
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("p")}
            AND   {KeptKeysSql}
        ),
        /* #7909: each series' latest stored row before the window, the baseline the first in-window sample's block and
           WAL increments are taken against. The collector stores a row only for a pass with new calls, and
           pg_stat_statements advances the block and WAL counters only on a call, so that row carries the cumulative
           figures every pass between it and the first in-window sample also saw, and the difference is exactly the
           interval that sample's stored delta_calls covers. Without it a statement that ran in one collection interval
           of the window, one stored row with its previous row hours earlier, would read 0 on every block and WAL figure.
           Bounded to SeedLookbackSql (one day, the chunk interval) before the window start: one pass over at most two
           chunks beside the window's own, filtered to the series the window holds, never the series' whole history. A
           series idle for longer than that reads as one with no earlier row and starts its block figures at its second
           in-window sample. */
        seed AS (
            SELECT DISTINCT ON (p.queryid, p.database_id, p.user_id, p.toplevel)
                p.queryid,
                p.database_id,
                p.database_name,
                p.collection_time,
                p.user_id,
                p.toplevel,
                p.calls,
                p.delta_calls,
                p.delta_total_exec_time_ms,
                p.delta_rows,
                p.max_exec_time_ms,
                p.max_exec_peakmem_bytes,
                p.shared_blks_hit,
                p.shared_blks_read,
                p.storage_blks_read,
                p.orcache_blks_hit,
                p.temp_blks_read,
                p.temp_blks_written,
                p.wal_bytes,
                p.jit_functions,
                p.jit_time_ms,
                CAST(p.calls AS double precision) * (power(p.stddev_exec_time_ms, 2) + power(p.mean_exec_time_ms, 2)) AS sum_sq_exec_time
            FROM pg_statement_stats AS p
            WHERE p.server_id = $1
            AND   p.collection_time <= $2
            AND   p.collection_time >= $2 - {SeedLookbackSql}
            AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("p")}
            AND   {KeptKeysSql}
            AND   EXISTS (SELECT 1
                          FROM in_window AS w
                          WHERE w.queryid = p.queryid
                          AND   w.database_id = p.database_id
                          AND   w.user_id = p.user_id
                          AND   w.toplevel = p.toplevel)
            ORDER BY p.queryid, p.database_id, p.user_id, p.toplevel, p.collection_time DESC
        ),
        differenced AS (
            SELECT
                queryid,
                database_id,
                database_name,
                collection_time,
                user_id,
                /* The stored deltas, each the interval that ended at its sample, as the collector measured it against its
                   previous pass. The block and WAL increments below cover the same intervals. */
                delta_calls,
                delta_total_exec_time_ms,
                delta_rows,
                max_exec_time_ms,
                max_exec_peakmem_bytes,
                /* Carried RAW alongside their deltas (#2625). The aggregate below has to separate two
                   states that both arrive as a NULL sum: a series with one sample in the window (no
                   measurable interval, so 0 is right) and a source that never reported the column at all
                   (self-hosted PostgreSQL, where 0 would be a false statement about Aurora hardware).
                   Only the undifferenced column can tell them apart. */
                storage_blks_read AS raw_storage_blks_read,
                orcache_blks_hit  AS raw_orcache_blks_hit,
                wal_bytes         AS raw_wal_bytes,
                /* #12054: the JIT counters and the sum of squares, undifferenced beside their deltas for the same reason. */
                jit_functions     AS raw_jit_functions,
                jit_time_ms       AS raw_jit_time_ms,
                sum_sq_exec_time  AS raw_sum_sq_exec_time,
                /* #7909: the increment follows how the collector classified the sample's interval. delta_calls equal to
                   calls is a first sighting or a reset the collector could date, credited with the entry's whole accrual,
                   so the block figure is the cumulative value too and there is nothing earlier to difference against.
                   delta_calls of 0 is an interval the collector could not measure (a first sighting or reset it could not
                   date, or a gap past its max-gap policy), and the block figure is 0 beside it. Otherwise the increment is
                   the difference from the series' previous row, the seed row for the first in-window sample, clamped at 0
                   so a reset between two measured samples drops that interval rather than going negative. */
                CASE WHEN delta_calls = calls THEN shared_blks_hit   WHEN delta_calls = 0 THEN 0 ELSE GREATEST(shared_blks_hit   - LAG(shared_blks_hit)   OVER series, 0) END AS d_shared_blks_hit,
                CASE WHEN delta_calls = calls THEN shared_blks_read  WHEN delta_calls = 0 THEN 0 ELSE GREATEST(shared_blks_read  - LAG(shared_blks_read)  OVER series, 0) END AS d_shared_blks_read,
                CASE WHEN delta_calls = calls THEN storage_blks_read WHEN delta_calls = 0 THEN 0 ELSE GREATEST(storage_blks_read - LAG(storage_blks_read) OVER series, 0) END AS d_storage_blks_read,
                CASE WHEN delta_calls = calls THEN orcache_blks_hit  WHEN delta_calls = 0 THEN 0 ELSE GREATEST(orcache_blks_hit  - LAG(orcache_blks_hit)  OVER series, 0) END AS d_orcache_blks_hit,
                CASE WHEN delta_calls = calls THEN temp_blks_read    WHEN delta_calls = 0 THEN 0 ELSE GREATEST(temp_blks_read    - LAG(temp_blks_read)    OVER series, 0) END AS d_temp_blks_read,
                CASE WHEN delta_calls = calls THEN temp_blks_written WHEN delta_calls = 0 THEN 0 ELSE GREATEST(temp_blks_written - LAG(temp_blks_written) OVER series, 0) END AS d_temp_blks_written,
                CASE WHEN delta_calls = calls THEN wal_bytes         WHEN delta_calls = 0 THEN 0 ELSE GREATEST(wal_bytes         - LAG(wal_bytes)         OVER series, 0) END AS d_wal_bytes,
                CASE WHEN delta_calls = calls THEN jit_functions     WHEN delta_calls = 0 THEN 0 WHEN jit_functions    IS NULL OR LAG(jit_functions)    OVER series IS NULL THEN NULL ELSE GREATEST(jit_functions     - LAG(jit_functions)     OVER series, 0) END AS d_jit_functions,
                CASE WHEN delta_calls = calls THEN jit_time_ms       WHEN delta_calls = 0 THEN 0 WHEN jit_time_ms       IS NULL OR LAG(jit_time_ms)      OVER series IS NULL THEN NULL ELSE GREATEST(jit_time_ms       - LAG(jit_time_ms)       OVER series, 0) END AS d_jit_time_ms,
                /* #12054: the sum of squares follows the same rule as every column above (a reset or first sighting credits the whole figure, an unmeasured
                   interval 0, otherwise the clamped difference), so a reset inside the window drops that interval and never goes negative. The JIT and sum-of-squares
                   differences are NULL when either operand is NULL (a row stored before V369, the first row after one, a row an older build wrote), because
                   GREATEST skips NULLs and would read the missing figure as a 0 interval that still carries its calls and time. */
                CASE WHEN delta_calls = calls THEN sum_sq_exec_time  WHEN delta_calls = 0 THEN 0 WHEN sum_sq_exec_time IS NULL OR LAG(sum_sq_exec_time) OVER series IS NULL THEN NULL ELSE GREATEST(sum_sq_exec_time  - LAG(sum_sq_exec_time)  OVER series, 0) END AS d_sum_sq_exec_time
            FROM (SELECT * FROM in_window UNION ALL SELECT * FROM seed) AS samples
            WINDOW series AS (
                PARTITION BY queryid, database_id, user_id, toplevel
                ORDER BY collection_time
            )
        ),
        /* #8054: the ranked page, every figure a caller reads except the text. The text is joined onto these rows
           below, after the ORDER BY and the LIMIT, so the store is read once per returned row and never per sample. */
        {rankedName} AS (
        SELECT
            /* #2554: QUALIFIED, and both of these references need it. The LEFT JOIN below puts
               t.queryid in scope alongside differenced.queryid, which made a bare `queryid`
               ambiguous (42702) in the select list AND in the GROUP BY. That is a PARSE-time
               error, so the read threw on every call from #2219 onward, on every engine,
               whether or not the store held a single row. Qualifying only the GROUP BY -- the
               obvious one-line fix -- still fails here, on the select list. */
            differenced.queryid AS queryid,
            database_id,
            CAST(SUM(delta_calls) AS bigint) AS calls,
            CAST(SUM(delta_total_exec_time_ms) AS bigint) AS total_exec_time_ms,
            CAST(SUM(delta_rows) AS bigint) AS rows_returned,
            MAX(max_exec_time_ms) AS max_exec_time_ms,
            /* coalesce to 0, not to the cumulative value: a series with no row before the window and one sample in it
               has no measurable interval unless the collector credited that sample (the CASE in the CTE above). */
            CAST(coalesce(SUM(d_shared_blks_hit), 0) AS bigint) AS shared_blks_hit,
            CAST(coalesce(SUM(d_shared_blks_read), 0) AS bigint) AS shared_blks_read,
            /* NULL when the source never reported it, 0 when it did and the window holds no interval.
               COUNT ignores NULLs, so COUNT(raw_*) = 0 means every sample was silent. */
            CASE WHEN COUNT(raw_storage_blks_read) = 0 THEN NULL
                 ELSE CAST(coalesce(SUM(d_storage_blks_read), 0) AS bigint) END AS storage_blks_read,
            CASE WHEN COUNT(raw_orcache_blks_hit) = 0 THEN NULL
                 ELSE CAST(coalesce(SUM(d_orcache_blks_hit), 0) AS bigint) END AS orcache_blks_hit,
            CAST(coalesce(SUM(d_temp_blks_read), 0) AS bigint) AS temp_blks_read,
            CAST(coalesce(SUM(d_temp_blks_written), 0) AS bigint) AS temp_blks_written,
            /* #6836: NULL when the source never reported WAL (pg_stat_statements before 1.8 has no wal_* columns),
               0 when it did and the window holds no interval. */
            {WalBytesWindowSql} AS wal_bytes,
            CAST(MAX(max_exec_peakmem_bytes) AS bigint) AS max_exec_peakmem_bytes,
            /* #12054: NULL when the source never reported JIT (pg_stat_statements before 1.10), 0 when it did and the window holds no interval. */
            CASE WHEN COUNT(raw_jit_time_ms) = 0 THEN NULL ELSE coalesce(SUM(d_jit_time_ms), 0) END AS jit_time_ms,
            CASE WHEN COUNT(raw_jit_functions) = 0 THEN NULL ELSE CAST(coalesce(SUM(d_jit_functions), 0) AS bigint) END AS jit_functions,
            /* #12054: the execution time of the intervals whose JIT time could be differenced, the denominator the JIT share is taken over. An interval
               with no JIT difference (a row from before V369, the first one after it) adds no JIT time, so its execution time is left out of the share too. */
            CASE WHEN COUNT(raw_jit_time_ms) = 0 THEN NULL
                 ELSE CAST(coalesce(SUM(delta_total_exec_time_ms) FILTER (WHERE d_jit_time_ms IS NOT NULL), 0) AS bigint) END AS jit_measured_exec_time_ms,
            /* #12054: the window's spread, pooled over the group's entries. Population variance = sum of squares / calls - mean^2, taken over the samples
               whose sum of squares could be differenced (a sample with none, a row from before V369 or the first one after it, is left out of the calls and
               the time too, so the mean matches; the interval difference is NULL, not 0, when either sum of squares is, because GREATEST skips NULLs). NULL when no sample carried a deviation or the window holds no calls; clamped at 0 against rounding. */
            CASE WHEN COUNT(raw_sum_sq_exec_time) = 0 OR coalesce(SUM(delta_calls) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL), 0) = 0 THEN NULL
                 ELSE sqrt(GREATEST(
                          SUM(d_sum_sq_exec_time) / SUM(delta_calls) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL)
                          - power(CAST(SUM(delta_total_exec_time_ms) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL) AS double precision)
                                  / SUM(delta_calls) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL), 2), 0)) END AS stddev_exec_time_ms,
            CASE WHEN COUNT(raw_sum_sq_exec_time) = 0 OR coalesce(SUM(delta_calls) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL), 0) = 0 THEN NULL
                 ELSE CAST(SUM(delta_total_exec_time_ms) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL) AS double precision)
                      / SUM(delta_calls) FILTER (WHERE d_sum_sq_exec_time IS NOT NULL) END AS mean_exec_time_ms,
            /* #3541 A7: the WINDOW's total, not the page's - see the remarks. The rank statement takes it before its LIMIT (#10418). */
            $7::bigint AS window_total_exec_time_ms,
            /* #7567: the service's own statement, decided per (user_id, database_id) ENTRY against the list the text fetch
               stored, over the entries that carried time in the window. Every one must be the service's, so a queryid the
               application also runs under another login is not flagged. */
            {IsServiceStatementSql} AS is_service_statement,
            /* #7731: the database's NAME, a carried attribute and never part of the key: the newest non-null name stored for this
               (queryid, database_id), so a rename shows the current name and a row from before the column existed still borrows the name a later
               snapshot of the same database carries. NULL when none was ever stored; the reply says "database <id>" then. */
            (array_agg(differenced.database_name ORDER BY differenced.collection_time DESC)
                FILTER (WHERE differenced.database_name IS NOT NULL))[1] AS database_name
        FROM differenced
        CROSS JOIN wal_signal
        /* #8054: joined here for own_entries alone, the small column is_service_statement reads. The service filter and the cap run in
           the rank statement (#10418), which joins it the same way. The text column is not referenced under the aggregate, so a stored
           statement's text is never fetched per sample. */
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid = differenced.queryid
        /* #7909: the seed rows are the baseline for the first in-window sample and are not samples of the window. */
        WHERE differenced.collection_time > $2
        GROUP BY differenced.queryid, database_id
        HAVING SUM(delta_total_exec_time_ms) > 0
        {rankedTail}
        SELECT
            ranked.queryid,
            ranked.database_id,
            ranked.calls,
            ranked.total_exec_time_ms,
            ranked.rows_returned,
            ranked.max_exec_time_ms,
            ranked.shared_blks_hit,
            ranked.shared_blks_read,
            ranked.storage_blks_read,
            ranked.orcache_blks_hit,
            ranked.temp_blks_read,
            ranked.temp_blks_written,
            ranked.wal_bytes,
            ranked.max_exec_peakmem_bytes,
            /* #2219: the statement text, from the (server_id, queryid) store, one index lookup per returned row (#8054).
               LEFT JOIN, so a queryid whose text has not been captured yet still ranks; it simply reads as null. The
               store is keyed on queryid alone, so a queryid that ranks under two databases carries the same text twice. */
            txt.query_text,
            ranked.window_total_exec_time_ms,
            ranked.is_service_statement,
            ranked.database_name,
            ranked.jit_time_ms,
            ranked.jit_functions,
            ranked.stddev_exec_time_ms,
            ranked.mean_exec_time_ms,
            ranked.jit_measured_exec_time_ms,
            /* #12050: NULL until the text fetch stores the statement, and for a statement the sensitive filter withholds. */
            txt.statement_fingerprint::text AS statement_fingerprint,
            /* #12244: the server-wide WAL flag, one value on every row, for the caller that says why wal_bytes is null. */
            (SELECT window_reports_wal FROM wal_signal) AS window_reports_wal{finalExtra}
        FROM {fromRanked}
        LEFT JOIN collect.pg_statement_text AS txt
               ON  txt.server_id = $1
               AND txt.queryid = ranked.queryid
        ORDER BY ranked.total_exec_time_ms DESC, ranked.queryid, ranked.database_id
        LIMIT $4
        """;

    /// <summary>
    /// The keys of the page, one row per (queryid, database_id) with the window's total and its WAL flag. <paramref name="tail"/>
    /// is what follows <c>grp</c>: the pin, order and cap of one read. A page takes the keys with <c>is_kept</c>: measured time above
    /// zero and past the service filter. The others count for the WAL flag only (#13879).
    /// <para>It reads only the stored <c>delta_total_exec_time_ms</c>, which needs no LAG, over six narrow columns (#10418).</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 whether the service's own statements stay in.</para>
    /// </summary>
    private static string BuildRankSql(string tail) => $"""
        WITH grp AS (
            SELECT
                differenced.queryid AS queryid,
                differenced.database_id AS database_id,
                SUM(differenced.delta_total_exec_time_ms) AS total_ms,
                /* #12244: whether any row of this key carries a cumulative WAL figure above zero. The tail reduces it to one flag over every key. */
                bool_or({WalReportedRowSql}) AS reports_wal,
                coalesce(SUM(differenced.delta_total_exec_time_ms) > 0, false) AND ($4 OR NOT {IsServiceStatementSql}) AS is_kept
            FROM (SELECT queryid, database_id, user_id, delta_total_exec_time_ms, wal_bytes, wal_records
                  FROM pg_statement_stats
                  WHERE server_id = $1
                  AND   collection_time > $2
                  AND   collection_time <= $3
                  /* #12088: the wait sampler's own sleep is idle time, not load, so it is out of the page and out of the window total
                     ($4 true keeps every other service statement). Per entry, so an application's own pg_sleep stays. in_window and seed
                     carry the same test, so a key's figures never include the sleep. */
                  AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("pg_statement_stats")}) AS differenced
            LEFT JOIN collect.pg_statement_text AS t
                   ON  t.server_id = $1
                   AND t.queryid = differenced.queryid
            GROUP BY differenced.queryid, differenced.database_id
        )
        {tail}
        """;

    /// <summary>The window total over the kept keys and the WAL flag over every key, so a statement that is not on the page still counts (#12244).</summary>
    private const string RankTotalsSql =
        "coalesce(CAST(SUM(total_ms) FILTER (WHERE is_kept) OVER () AS bigint), 0) AS window_total_exec_time_ms, bool_or(reports_wal) OVER () AS window_reports_wal";

    /// <summary>
    /// The rows of the kept keys, over <c>pg_statement_stats AS p</c>. The ANY is implied by the pair test and is there for the scan,
    /// which can apply a constant list but not a join (#13854). NULL <c>database_id</c> matches NULL.
    /// </summary>
    private const string KeptKeysSql =
        "p.queryid = ANY ($5::bigint[]) AND EXISTS (SELECT 1 FROM unnest($5::bigint[], $6::bigint[]) AS k(queryid, database_id) "
        + "WHERE k.queryid = p.queryid AND k.database_id IS NOT DISTINCT FROM p.database_id)";

    /// <summary>The page's keys: the window's first <c>$5</c> by execution time. Other parameters: <see cref="BuildRankSql"/>.</summary>
    public static readonly string PgTopQueriesRankSql = BuildRankSql($"""
        SELECT queryid, database_id, window_total_exec_time_ms, window_reports_wal, is_kept
        FROM (SELECT queryid, database_id, total_ms, is_kept, {RankTotalsSql} FROM grp) AS windowed
        WHERE is_kept
        ORDER BY total_ms DESC, queryid, database_id
        LIMIT $5
        """);

    /// <summary>
    /// #12273: the same keys pinned to one queryid in <c>$6</c> (every database that ran it), for the single-query page. The pin sits
    /// AFTER the window aggregates and BEFORE the cap, so the id is returned even when it ranks below <c>$5</c>, and
    /// <c>window_total_exec_time_ms</c> and the WAL flag stay the whole window's. <c>$4</c> still applies.
    /// </summary>
    public static readonly string PgTopQueriesPinnedRankSql = BuildRankSql($"""
        SELECT queryid, database_id, window_total_exec_time_ms, window_reports_wal, is_kept
        FROM (SELECT queryid, database_id, total_ms, is_kept, {RankTotalsSql} FROM grp) AS windowed
        WHERE is_kept AND queryid = $6
        ORDER BY total_ms DESC
        LIMIT $5
        """);

    /// <summary>#12291: every database that ran the queryid in <c>$5</c>, with no cap: <see cref="PgQueryDetailStatementsSql"/> counts them all.
    /// A database without measured time comes back with <c>is_kept</c> false, for the WAL flag alone.</summary>
    public static readonly string PgQueryDetailRankSql = BuildRankSql($"""
        SELECT queryid, database_id, window_total_exec_time_ms, window_reports_wal, is_kept
        FROM (SELECT queryid, database_id, is_kept, {RankTotalsSql} FROM grp) AS windowed
        WHERE queryid = $5
        """);

    /// <summary>The figures of the keys <see cref="PgTopQueriesRankSql"/> or <see cref="PgTopQueriesPinnedRankSql"/> returned. Parameters: <see cref="BuildFiguresSql"/>.</summary>
    public static readonly string PgTopQueriesSql = BuildFiguresSql("ranked", """
            ORDER BY SUM(delta_total_exec_time_ms) DESC
            LIMIT $4
            )
            """, "", "ranked");

    /// <summary>
    /// #12291: the single-query page's figures over the keys of <see cref="PgQueryDetailRankSql"/>, so at most <c>$4</c> rows and texts
    /// leave the store. $1 to $8 as in <see cref="BuildFiguresSql"/>, $9 database (NULL = all). <c>ranked_all</c> has
    /// no cap or text, <c>summary</c> counts it, and the left join returns one NULL-queryid summary row on no match.
    /// </summary>
    public static readonly string PgQueryDetailStatementsSql = BuildFiguresSql(
        "ranked_all", """
            )
            , summary AS (
                SELECT
                    COUNT(*) AS all_count,
                    coalesce(bool_and(is_service_statement), false) AS all_service,
                    COUNT(*) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS matched_count,
                    CAST(SUM(calls) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_calls,
                    CAST(SUM(total_exec_time_ms) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_total_exec_time_ms,
                    CAST(SUM(rows_returned) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_rows_returned,
                    CAST(SUM(shared_blks_hit) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_shared_blks_hit,
                    CAST(SUM(shared_blks_read) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_shared_blks_read,
                    CAST(SUM(temp_blks_read) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_temp_blks_read,
                    CAST(SUM(temp_blks_written) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_temp_blks_written,
                    CAST(SUM(wal_bytes) FILTER (WHERE ($9::text IS NULL OR database_name = $9)) AS bigint) AS sum_wal_bytes,
                    $7::bigint AS detail_window_total
                FROM ranked_all
            ),
            ranked AS (
                SELECT *
                FROM ranked_all
                WHERE ($9::text IS NULL OR database_name = $9)
                ORDER BY total_exec_time_ms DESC
                LIMIT $4
            )
            """, """
            ,
            summary.all_count, summary.all_service, summary.matched_count, summary.sum_calls, summary.sum_total_exec_time_ms,
            summary.sum_rows_returned, summary.sum_shared_blks_hit, summary.sum_shared_blks_read, summary.sum_temp_blks_read,
            summary.sum_temp_blks_written, summary.sum_wal_bytes, summary.detail_window_total
            """, "summary LEFT JOIN ranked ON true");

    /// <summary>The sums over the rows of one queryid that pass the database filter, taken in SQL over every one of them (#12291).</summary>
    public sealed record PgStatementDetailTotals(
        long Calls, long TotalExecTimeMs, long RowsReturned, long SharedBlocksHit, long SharedBlocksRead, long TempBlocksRead, long TempBlocksWritten, long? WalBytes);

    /// <summary>
    /// #12291: the pinned statement read of the single-query page. <c>Rows</c> holds at most the cap, already filtered by database. <c>AllRowCount</c> and
    /// <c>AllService</c> are over every database that ran the id, <c>MatchedCount</c> and <c>Totals</c> over the ones passing the filter.
    /// </summary>
    public sealed record PgQueryDetailStatementsPage(
        List<PgStatementRow> Rows, long WindowTotalExecTimeMs, int AllRowCount, bool AllService, int MatchedCount, PgStatementDetailTotals Totals,
        bool WindowReportsWal);

    /// <summary>
    /// #12291: reads <see cref="PgQueryDetailStatementsSql"/>: at most <paramref name="limit"/> rows of <paramref name="queryId"/> (the database filter
    /// applied before the cap) and the counts and sums over all of them, so a statement run in thousands of databases moves one page of rows and text.
    /// </summary>
    public static async Task<PgQueryDetailStatementsPage> GetPgQueryDetailStatementsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, long queryId, string? database,
        CancellationToken cancellationToken)
    {
        var rows = new List<PgStatementRow>();
        long windowTotal = 0;
        var allCount = 0;
        var allService = false;
        var matchedCount = 0;
        var reportsWal = false;
        var totals = new PgStatementDetailTotals(0, 0, 0, 0, 0, 0, 0, null);
        var clock = Stopwatch.StartNew();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var kept = await ReadKeptKeysAsync(connection, transaction, PgQueryDetailRankSql, SecondsLeft(clock), serverId, startUtc, endUtc, true, [queryId], cancellationToken);
        if (kept.QueryIds.Length == 0)
        {
            return new PgQueryDetailStatementsPage(rows, 0, 0, false, 0, totals, kept.WindowReportsWal);
        }

        await using var command = FiguresCommand(connection, transaction, PgQueryDetailStatementsSql, SecondsLeft(clock), serverId, startUtc, endUtc, limit, kept);
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(database) ? DBNull.Value : database, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            reportsWal = reader.GetBoolean(24);
            allCount = (int)reader.GetInt64(25);
            allService = reader.GetBoolean(26);
            matchedCount = (int)reader.GetInt64(27);
            long Sum(int i) => reader.IsDBNull(i) ? 0 : reader.GetInt64(i);
            totals = new PgStatementDetailTotals(Sum(28), Sum(29), Sum(30), Sum(31), Sum(32), Sum(33), Sum(34), reader.IsDBNull(35) ? null : reader.GetInt64(35));
            windowTotal = reader.GetInt64(36);
            if (!reader.IsDBNull(0))
            {
                rows.Add(ReadRow(reader));
            }
        }

        return new PgQueryDetailStatementsPage(rows, windowTotal, allCount, allService, matchedCount, totals, reportsWal);
    }

    /// <summary>The keys a rank statement kept, as the two parallel arrays the figures statement takes, and the window's total and WAL flag.</summary>
    internal sealed record KeptKeys(long[] QueryIds, long?[] DatabaseIds, long WindowTotalExecTimeMs, bool WindowReportsWal);

    /// <summary>
    /// The first of the two statements of a page (#13854). The caller runs both in one REPEATABLE READ transaction, so a collection or a
    /// purge between them cannot make the rows disagree with the window total.
    /// </summary>
    internal static async Task<KeptKeys> ReadKeptKeysAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string rankSql, int timeoutSeconds, int serverId, DateTime startUtc, DateTime endUtc,
        bool includeServiceStatements, object[] tailParameters, CancellationToken cancellationToken)
    {
        await using var command = PageCommand(connection, transaction, rankSql, timeoutSeconds, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(includeServiceStatements);
        foreach (var parameter in tailParameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        var queryIds = new List<long>();
        var databaseIds = new List<long?>();
        long windowTotal = 0;
        var reportsWal = false;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            windowTotal = reader.GetInt64(2);
            reportsWal = reader.GetBoolean(3);
            /* A NULL queryid can take a place of the cap but matches no row. */
            if (reader.GetBoolean(4) && !reader.IsDBNull(0))
            {
                queryIds.Add(reader.GetInt64(0));
                databaseIds.Add(reader.IsDBNull(1) ? null : reader.GetInt64(1));
            }
        }

        return new KeptKeys(queryIds.ToArray(), databaseIds.ToArray(), windowTotal, reportsWal);
    }

    /// <summary>The second statement: the figures of <paramref name="kept"/>, parameters $1 to $8 bound.</summary>
    internal static NpgsqlCommand FiguresCommand(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string figuresSql, int timeoutSeconds, int serverId, DateTime startUtc, DateTime endUtc,
        int limit, KeptKeys kept)
    {
        var command = PageCommand(connection, transaction, figuresSql, timeoutSeconds, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(kept.QueryIds);
        command.Parameters.AddWithValue(kept.DatabaseIds);
        command.Parameters.AddWithValue(kept.WindowTotalExecTimeMs);
        command.Parameters.AddWithValue(kept.WindowReportsWal);
        return command;
    }

    /// <summary>The two statements of a page share one time limit: what is left of it on <paramref name="clock"/>, at least a second.</summary>
    private static int SecondsLeft(Stopwatch clock) => Math.Max(1, StorageCommandDeadlines.McpReadSeconds - (int)clock.Elapsed.TotalSeconds);

    /// <summary>A statement of the page with $1 to $3 bound.</summary>
    private static NpgsqlCommand PageCommand(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int timeoutSeconds, int serverId, DateTime startUtc, DateTime endUtc)
    {
        var command = new NpgsqlCommand(sql, connection, transaction)
        {
            CommandTimeout = timeoutSeconds,
        };
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then converts these naive timestamp columns at the
           store session's TimeZone, so east of UTC every fresh row falls out of the window. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return command;
    }

    internal static PgStatementRow ReadRow(NpgsqlDataReader reader) => new(
        reader.GetInt64(0),
        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
        reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
        reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
        reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
        reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
        reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
        reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
        reader.IsDBNull(8) ? null : reader.GetInt64(8),
        reader.IsDBNull(9) ? null : reader.GetInt64(9),
        reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
        reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
        reader.IsDBNull(12) ? null : reader.GetInt64(12),
        reader.IsDBNull(13) ? null : reader.GetInt64(13),
        reader.IsDBNull(14) ? null : reader.GetString(14),
        !reader.IsDBNull(16) && reader.GetBoolean(16),
        reader.IsDBNull(17) ? null : reader.GetString(17),
        reader.IsDBNull(18) ? null : reader.GetDouble(18),
        reader.IsDBNull(19) ? null : reader.GetInt64(19),
        reader.IsDBNull(20) ? null : reader.GetDouble(20),
        reader.IsDBNull(21) ? null : reader.GetDouble(21),
        reader.IsDBNull(22) ? null : reader.GetInt64(22),
        reader.IsDBNull(23) ? null : reader.GetString(23));

    /// <summary>
    /// The unpaged read the WPF Viewer's grid calls, at <see cref="PgTopQueriesGridRowCap"/>. The window total is dropped here because
    /// the grid has no column for it.
    /// </summary>
    public static async Task<List<PgStatementRow>> GetPgTopQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        (await GetPgTopQueriesPageAsync(postgres, serverId, startUtc, endUtc, PgTopQueriesGridRowCap, cancellationToken)).Rows;

    /// <summary>
    /// The paged read: <paramref name="limit"/> rows, heaviest first, and the whole window's execution time
    /// beside them. The MCP tool asks for <c>limit + 1</c> so it can OBSERVE truncation rather than infer it.
    /// </summary>
    public static Task<PgTopQueriesPage> GetPgTopQueriesPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetPgTopQueriesPageAsync(postgres, serverId, startUtc, endUtc, limit, includeServiceStatements: true, cancellationToken);

    /// <summary>
    /// The paged read with the service's own statements (#7567) optionally left out BEFORE the cap, so they cannot take a
    /// slot of the <paramref name="limit"/>. Change Watch passes <c>false</c>.
    /// </summary>
    public static Task<PgTopQueriesPage> GetPgTopQueriesPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        bool includeServiceStatements, CancellationToken cancellationToken = default) =>
        GetPgTopQueriesPageAsync(postgres, serverId, startUtc, endUtc, limit, includeServiceStatements, queryId: null, cancellationToken);

    /// <summary>
    /// #12273: the paged read pinned to <paramref name="queryId"/> (null reads what the overload above reads). A pinned read
    /// returns that id, one row per database that ran it, even when it ranks below <paramref name="limit"/>.
    /// </summary>
    public static async Task<PgTopQueriesPage> GetPgTopQueriesPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        bool includeServiceStatements, long? queryId, CancellationToken cancellationToken)
    {
        var rows = new List<PgStatementRow>();
        long windowTotalExecTimeMs = 0;
        var windowReportsWal = true;
        var clock = Stopwatch.StartNew();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        var kept = await ReadKeptKeysAsync(
            connection, transaction, queryId is null ? PgTopQueriesRankSql : PgTopQueriesPinnedRankSql, SecondsLeft(clock), serverId, startUtc, endUtc,
            includeServiceStatements, queryId is null ? [limit] : [limit, queryId.Value], cancellationToken);
        if (kept.QueryIds.Length == 0)
        {
            return new PgTopQueriesPage(rows, windowTotalExecTimeMs, windowReportsWal);
        }

        await using var command = FiguresCommand(connection, transaction, PgTopQueriesSql, SecondsLeft(clock), serverId, startUtc, endUtc, limit, kept);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* The rank statement's total and WAL flag, the same on every row. */
            windowTotalExecTimeMs = reader.IsDBNull(15) ? 0 : reader.GetInt64(15);
            windowReportsWal = reader.IsDBNull(24) || reader.GetBoolean(24);
            rows.Add(ReadRow(reader));
        }

        return new PgTopQueriesPage(rows, windowTotalExecTimeMs, windowReportsWal);
    }

    /// <summary>
    /// #12050: one statement fingerprint summed across the databases of one server. <c>DatabaseCount</c> is the databases that ran it.
    /// The fastest and slowest mean are over databases with at least <see cref="PgFingerprintSignal.MinCalls"/> calls (NULL when fewer
    /// than two), so a database that ran it once cannot set the spread.
    /// </summary>
    public sealed record PgFingerprintGroupRow(
        string StatementFingerprint, int DatabaseCount, long Calls, long TotalExecTimeMs, long RowsReturned, double MaxExecTimeMs,
        bool IsServiceStatement, double? FastestMeanMs, double? SlowestMeanMs, string? QueryText);

    /// <summary>The grouped page, the window's whole execution time (every statement, with or without a fingerprint) and the part of it with no fingerprint.</summary>
    public sealed record PgFingerprintGroupPage(List<PgFingerprintGroupRow> Rows, long WindowTotalExecTimeMs, long NoFingerprintExecTimeMs);

    /// <summary>
    /// #12050: the top-queries read grouped by fingerprint. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the calls a database
    /// needs to count in the spread (<see cref="PgFingerprintSignal.MinCalls"/>). Sums the stored deltas only, so a figure matches the
    /// default read's sum over the same queryids. No block or WAL figures, which need per-series differencing. Statements with no
    /// fingerprint rank in no row. <c>no_fingerprint_exec_time_ms</c> is the part of <c>window_total_exec_time_ms</c> with no fingerprint.
    /// </summary>
    public static readonly string PgTopFingerprintsSql = $"""
        WITH per_db AS (
            SELECT
                t.statement_fingerprint AS statement_fingerprint,
                differenced.database_id AS database_id,
                CAST(SUM(differenced.delta_calls) AS bigint) AS calls,
                CAST(SUM(differenced.delta_total_exec_time_ms) AS bigint) AS total_ms,
                CAST(SUM(differenced.delta_rows) AS bigint) AS rows_returned,
                MAX(differenced.max_exec_time_ms) AS max_ms,
                MIN(differenced.queryid) AS any_queryid,
                {IsServiceStatementSql} AS is_service
            FROM (SELECT queryid, database_id, user_id, delta_calls, delta_total_exec_time_ms, delta_rows, max_exec_time_ms
                  FROM pg_statement_stats
                  WHERE server_id = $1
                  AND   collection_time > $2
                  AND   collection_time <= $3
                  /* #12392: the wait sampler's own sleep is out of the list and out of both totals, as in the default read (#12088). */
                  AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("pg_statement_stats")}) AS differenced
            LEFT JOIN collect.pg_statement_text AS t
                   ON  t.server_id = $1
                   AND t.queryid = differenced.queryid
            GROUP BY t.statement_fingerprint, differenced.database_id
            HAVING SUM(differenced.delta_total_exec_time_ms) > 0
        ),
        totals AS (
            SELECT
                CAST(coalesce(SUM(total_ms), 0) AS bigint) AS window_total_exec_time_ms,
                CAST(coalesce(SUM(total_ms) FILTER (WHERE statement_fingerprint IS NULL), 0) AS bigint) AS no_fingerprint_exec_time_ms
            FROM per_db
        ),
        grouped AS (
            SELECT
                statement_fingerprint,
                CAST(COUNT(*) AS integer) AS database_count,
                CAST(SUM(calls) AS bigint) AS calls,
                CAST(SUM(total_ms) AS bigint) AS total_exec_time_ms,
                CAST(SUM(rows_returned) AS bigint) AS rows_returned,
                MAX(max_ms) AS max_exec_time_ms,
                bool_and(is_service) AS is_service_statement,
                MIN(CAST(total_ms AS double precision) / calls) FILTER (WHERE calls >= $5) AS fastest_mean_ms,
                MAX(CAST(total_ms AS double precision) / calls) FILTER (WHERE calls >= $5) AS slowest_mean_ms,
                COUNT(*) FILTER (WHERE calls >= $5) AS compared,
                MIN(any_queryid) AS any_queryid
            FROM per_db
            WHERE statement_fingerprint IS NOT NULL
            GROUP BY statement_fingerprint
            ORDER BY SUM(total_ms) DESC, statement_fingerprint
            LIMIT $4
        )
        SELECT
            grouped.statement_fingerprint::text AS statement_fingerprint,
            grouped.database_count,
            grouped.calls,
            grouped.total_exec_time_ms,
            grouped.rows_returned,
            grouped.max_exec_time_ms,
            grouped.is_service_statement,
            CASE WHEN grouped.compared >= 2 THEN grouped.fastest_mean_ms END,
            CASE WHEN grouped.compared >= 2 THEN grouped.slowest_mean_ms END,
            txt.query_text,
            totals.window_total_exec_time_ms,
            totals.no_fingerprint_exec_time_ms
        FROM grouped
        CROSS JOIN totals
        LEFT JOIN collect.pg_statement_text AS txt
               ON  txt.server_id = $1
               AND txt.queryid = grouped.any_queryid
        ORDER BY grouped.total_exec_time_ms DESC, grouped.statement_fingerprint
        """;

    /// <summary>#12050: the page for <see cref="PgTopFingerprintsSql"/>, <paramref name="limit"/> fingerprints, heaviest first. Empty when none ranks.</summary>
    public static async Task<PgFingerprintGroupPage> GetPgTopFingerprintsPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgFingerprintGroupRow>();
        long windowTotal = 0, noFingerprint = 0;
        await using var command = postgres.CreateCommand(PgTopFingerprintsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(PgFingerprintSignal.MinCalls);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            windowTotal = reader.GetInt64(10);
            noFingerprint = reader.GetInt64(11);
            rows.Add(new PgFingerprintGroupRow(
                reader.GetString(0),
                reader.GetInt32(1),
                reader.GetInt64(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                !reader.IsDBNull(6) && reader.GetBoolean(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetDouble(8),
                reader.IsDBNull(9) ? null : reader.GetString(9)));
        }

        return new PgFingerprintGroupPage(rows, windowTotal, noFingerprint);
    }

    /// <summary>
    /// #4677: the eviction passes the window recorded. The collector renders <c>statements_dealloc=N</c> onto
    /// <c>collection_log.error_message</c> of each run that knew the counter (0 means known, none), after the host note and a space
    /// or semicolon, so the pattern anchors on the start or one of those characters. <c>known</c> is whether any run carried the
    /// label, and the sum is NULL when none did. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string EvictionPassesSql =
        "SELECT count(m.n) > 0, sum(m.n)\n"
        + "FROM (SELECT substring(error_message FROM '(?:^|[ ;])" + ServerEpoch.StatementsDeallocMeasurement + "=([0-9]+)')::bigint AS n\n"
        + "      FROM collection_log\n"
        + "      WHERE server_id = $1\n"
        + "      AND   collector_name = 'pg_statement_stats'\n"
        + "      AND   collection_time > $2\n"
        + "      AND   collection_time <= $3\n"
        + "      AND   error_message LIKE '%" + ServerEpoch.StatementsDeallocMeasurement + "=%') AS m";

    /// <summary>
    /// #4677: the server's latest recorded <c>pg_stat_statements.max</c> (server-wide row). $1 server_id.
    /// </summary>
    public const string StatementsMaxSql = """
        SELECT setting
        FROM pg_server_config
        WHERE server_id = $1
        AND   name = 'pg_stat_statements.max'
        AND   database_name IS NULL
        AND   role_name IS NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// #8075: whether an unknown counter is explained by the Aurora native path. Returns the registry's engine kind, whether the
    /// extension inventory has ever listed <c>pg_stat_statements</c>, and whether the latest row of any database it saw has the extension
    /// created. The inventory does not mark the database the statements collector connects to, so only "created in no database" is a
    /// known condition. $1 server_id.
    /// </summary>
    public const string StatementsExtensionStandingSql = """
        SELECT s.engine_kind,
               EXISTS (SELECT 1
                       FROM pg_extension_availability AS a
                       WHERE a.server_id = s.server_id
                       AND   a.extension_name = 'pg_stat_statements') AS inventoried,
               EXISTS (SELECT 1
                       FROM (SELECT DISTINCT ON (database_name) state
                             FROM pg_extension_availability
                             WHERE server_id = s.server_id
                             AND   extension_name = 'pg_stat_statements'
                             ORDER BY database_name, collection_time DESC) AS latest
                       WHERE latest.state IN ('installed', 'outdated')) AS created_somewhere
        FROM servers AS s
        WHERE s.server_id = $1
        """;

    /// <summary>Whether a statement collection run succeeded in the window. $1 server_id, $2/$3 window (naive UTC).</summary>
    public const string StatementsCollectorRanSql = """
        SELECT EXISTS (SELECT 1
                       FROM collection_log
                       WHERE server_id = $1
                       AND   collector_name = 'pg_statement_stats'
                       AND   collection_time > $2
                       AND   collection_time <= $3
                       AND   status = 'SUCCESS')
        """;

    /// <summary>What the window's collection runs recorded about pg_stat_statements evictions.</summary>
    /// <param name="Known">True when a run observed the counter. False means unknown, never zero.</param>
    /// <param name="EvictionPasses">Eviction passes in the window, null when <paramref name="Known"/> is false.</param>
    /// <param name="MaxEntries">The latest recorded pg_stat_statements.max, or null.</param>
    /// <param name="AuroraWithoutExtension">#8075: counter unknown, Aurora target, and no database has the extension,
    /// so <c>aurora_stat_statements()</c> is read and only <c>pg_stat_statements_info</c> is missing.</param>
    /// <param name="CollectorRan">False when the counter is unknown and no statement collection run succeeded in the window.</param>
    public sealed record PgEvictionInfo(bool Known, long? EvictionPasses, long? MaxEntries, bool AuroraWithoutExtension = false, bool CollectorRan = true);

    /// <summary>#4677: the eviction disclosure inputs for one server and window.</summary>
    public static async Task<PgEvictionInfo> GetEvictionInfoAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        bool known = false;
        long? passes = null;
        await using (var command = postgres.CreateCommand(EvictionPassesSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                known = !reader.IsDBNull(0) && reader.GetBoolean(0);
                passes = known && !reader.IsDBNull(1) ? Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture) : null;
            }
        }

        /* #8075: only an unknown counter needs explaining, so the registry and the inventory are read only then. */
        bool auroraWithoutExtension = false;
        bool collectorRan = true;
        if (!known)
        {
            await using (var ran = postgres.CreateCommand(StatementsCollectorRanSql))
            {
                ran.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                ran.Parameters.AddWithValue(serverId);
                ran.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
                ran.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
                collectorRan = await ran.ExecuteScalarAsync(cancellationToken) is true;
            }

            await using var command = postgres.CreateCommand(StatementsExtensionStandingSql);
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                var engineKind = reader.IsDBNull(0) ? null : reader.GetString(0);
                var inventoried = !reader.IsDBNull(1) && reader.GetBoolean(1);
                var createdSomewhere = !reader.IsDBNull(2) && reader.GetBoolean(2);
                auroraWithoutExtension = MonitoredEngineKind.IsAurora(engineKind) && inventoried && !createdSomewhere;
            }
        }

        long? max = null;
        await using (var command = postgres.CreateCommand(StatementsMaxSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            var value = await command.ExecuteScalarAsync(cancellationToken);
            if (value is string text && long.TryParse(text, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsed))
            {
                max = parsed;
            }
        }

        return new PgEvictionInfo(known, passes, max, auroraWithoutExtension, collectorRan);
    }
}
