/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
    /// One row per query shape over the window.
    /// <para><c>QueryId</c> rather than text: the collector does not store statement text yet, and
    /// <c>queryid</c> is the join key anyway. It is stable within a major version but NOT across one, so
    /// a consumer must not treat it as a permanent identifier.</para>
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
    /// One page of the top-queries read, plus the denominator its shares are taken over.
    /// <para><c>WindowTotalExecTimeMs</c> is the execution time of EVERY query shape that ran in the window,
    /// not of the rows on the page (#3541 A7). It comes off the same statement as the rows — a window
    /// aggregate over the grouped result, evaluated before <c>LIMIT</c> cuts it — so it cannot drift from
    /// them and costs no second read. It lives on the page rather than on <see cref="PgStatementRow"/>
    /// because it is a fact about the window, not about a statement, and a per-row copy would either
    /// widen every consumer's projection or invite a reader to sum it.</para>
    /// <para>Zero when the window holds no rows: the <c>HAVING</c> admits only shapes that ran, so a
    /// zero total and an empty page are the same fact stated twice.</para>
    /// <para><c>WindowReportsWal</c> (#12244) is whether any shape of the window, on or off the page, carries a cumulative WAL figure
    /// above zero. False means the server accounts no WAL per statement and every row's <c>WalBytes</c> is null. True when the page is empty
    /// or the caller built the page without reading it.</para>
    /// </summary>
    public sealed record PgTopQueriesPage(List<PgStatementRow> Rows, long WindowTotalExecTimeMs, bool WindowReportsWal = true);

    /// <summary>
    /// The row cap the unpaged read binds — the <c>50</c> this query carried as a literal <c>LIMIT</c> from the
    /// day it was written. The WPF Viewer's top-queries grid is the remaining caller of that read and keeps
    /// reading exactly what it always read; the MCP tool binds the caller's own <c>limit</c> through
    /// <see cref="GetPgTopQueriesPageAsync"/> instead, because a tool that advertised a limit up to 1,000 and
    /// silently served 50 was the hidden-cap shape #3541 A3 named (this read was not in A3's list; A7 found it
    /// because the page-scoped share was computed over those 50).
    /// </summary>
    public const int PgTopQueriesGridRowCap = 50;

    /// <summary>
    /// The window's WAL figure for a statement, as one aggregate expression over a differenced series that carries
    /// <c>raw_wal_bytes</c> (the undifferenced column) beside <c>d_wal_bytes</c> (its <c>GREATEST(x - LAG(x), 0)</c>
    /// delta). NULL when no sample reported the column (pg_stat_statements before 1.8 has no <c>wal_*</c> columns, so
    /// the collector sends NULL for them), 0 when one did and the window holds no interval. The delta alone cannot tell the two
    /// apart: <c>GREATEST(NULL - NULL, 0)</c> is 0 in PostgreSQL, so a series that never reported WAL differences to 0.
    /// <see cref="PgTopQueriesSql"/> and the bad-actor detail read (<c>PgTargetDrillDownCollector</c>) both splice this
    /// text, so the rule lives once (#6836).
    /// <para>#12244: also NULL when <c>window_reports_wal</c> is false. That one-row column is supplied by each statement's
    /// <c>wal_signal</c> CTE and says whether any statement carries a cumulative WAL figure above zero (<see cref="WalReportedRowSql"/>).
    /// The scope differs: the top-queries flag covers the statements its rank pass keeps (rows after the window start, sampler sleep out,
    /// statements with execution time in the window, service statements only when asked for), the drill-down flag every statement row of
    /// the server in the window. A server that accounts no WAL per statement (Aurora keeps the columns at zero) reads NULL, not a zero.</para>
    /// </summary>
    public const string WalBytesWindowSql =
        "CASE WHEN COUNT(raw_wal_bytes) = 0 OR NOT bool_or(window_reports_wal) THEN NULL ELSE CAST(coalesce(SUM(d_wal_bytes), 0) AS bigint) END";

    /// <summary>
    /// #12244: one stored row that carries a cumulative WAL figure above zero, as a boolean expression over the stored columns. Both
    /// statements that splice <see cref="WalBytesWindowSql"/> take <c>window_reports_wal</c> from it over different scopes: the
    /// top-queries read as <c>bool_or</c> over the statements its rank pass keeps, the drill-down as an <c>EXISTS</c> over every statement
    /// row of the server in the window.
    /// </summary>
    public const string WalReportedRowSql = "(coalesce(wal_bytes, 0) > 0 OR coalesce(wal_records, 0) > 0)";

    /// <summary>
    /// #7909: how far before a window's start the per-series seed lookup reaches for the series' latest stored row, the
    /// baseline the first in-window sample's block and WAL increments are taken against. One chunk interval (one day),
    /// so the lookup is one pass over at most two chunks beside the window's own, never a series' whole history; a
    /// series idle for longer reads as one with no earlier row. <see cref="PgTopQueriesSql"/> and the PG_BAD_ACTOR
    /// drill-down (<c>PgTargetDrillDownCollector.PgTargetBadActorDetailSql</c>) both splice this text, so the bound
    /// lives once and the two reads difference a statement against the same row.
    /// </summary>
    public const string SeedLookbackSql = "INTERVAL '1 day'";

    /// <summary>
    /// #7567: whether a (queryid, database_id) group is the monitoring service's own statement, as one aggregate over the
    /// differenced entries that carried time: every one's <c>(user_id, database_id)</c> must be in the <c>own_entries</c>
    /// list the text fetch stored for the queryid. Per entry, so the application's statement under another login is false.
    /// </summary>
    private const string IsServiceStatementSql =
        "coalesce(bool_and(coalesce(jsonb_contains(t.own_entries, "
        + "jsonb_build_array(jsonb_build_object('u', differenced.user_id, 'd', differenced.database_id))), false)) "
        + "FILTER (WHERE delta_total_exec_time_ms > 0), false)";

    /// <summary>
    /// Every counter is reported for the WINDOW, never as a lifetime total. Summing the cumulative
    /// counters directly would multiply each query's whole history by the number of snapshots in the
    /// window, so the time/call/row figures come from the stored delta columns and the block/WAL figures
    /// are differenced here. Every counter covers the same intervals (#7909): a stored delta is the interval
    /// that ended at its sample, and the block and WAL increments cover those same intervals because a series'
    /// first sample in the window is differenced against the series' latest stored row before the window (the
    /// <c>seed</c> CTE), a sample the collector credited with its whole accrual (stored with
    /// <c>delta_calls = calls</c>) contributes its cumulative figures, and a sample it could not measure
    /// (<c>delta_calls = 0</c>) contributes nothing on any counter. A statement that ran in one collection
    /// interval of the window has one stored row in it, because the collector stores nothing for a pass with
    /// no new calls, and it ranks with that row's deltas and its increment since the row before the window.
    /// <para>The block and WAL columns keep no stored deltas, and reporting them as the window's MAX —
    /// which is what this read used to do — put a lifetime cumulative figure in the same row as a
    /// windowed one. A consumer has no way to see that: it reads <c>total_exec_time_ms</c> for the last
    /// hour beside <c>shared_blks_read</c> since the last <c>pg_stat_statements_reset()</c>, possibly
    /// weeks earlier, and any per-call ratio it derives is nonsense. So the difference is computed at
    /// read time instead, per series, which needs no new stored state.</para>
    /// <para><c>GREATEST(value - LAG(value), 0)</c> is what makes that safe. A counter reset — an
    /// explicit <c>pg_stat_statements_reset()</c>, an eviction and re-entry, or a major-version upgrade
    /// (queryid is not stable across majors) — makes one difference negative, and a plain
    /// last-minus-first would report that as a large negative or silently wrong figure. Clamping each
    /// interval at zero drops exactly the reset interval and keeps the rest, which is the same rule the
    /// stored delta machinery applies.</para>
    /// <para>The LAG partition is the FULL series identity (queryid, database_id, user_id, toplevel),
    /// matching how the stored deltas are keyed: the same normalized statement run by another user or
    /// against another database is a separate pg_stat_statements entry with its own counters, so
    /// differencing across those would interleave series. The outer aggregation then rolls up to
    /// (queryid, database_id), which is the grain a "top queries" answer wants.</para>
    /// <para><c>max_exec_peakmem_bytes</c> and <c>max_exec_time_ms</c> stay MAX — they are high-water
    /// marks, not counters, and differencing a high-water mark would be meaningless.</para>
    /// <para><b><c>window_total_exec_time_ms</c> is the whole window's figure, on every row</b> (#3541 A7).
    /// Since #10418 it is <c>SUM(total_ms) OVER ()</c> in <c>top</c>, a window aggregate over <c>grp</c>'s grouped result:
    /// PostgreSQL evaluates it after <c>grp</c>'s <c>HAVING</c> and the <c>$5</c> filter and before <c>top</c>'s
    /// <c>ORDER BY</c> / <c>LIMIT</c>, so the value is the sum across every shape that passes them, not across the
    /// rows the cap lets through. The final select reads it as <c>(SELECT MAX(window_total_exec_time_ms) FROM top)</c>.
    /// The tool used to divide each row by the sum of the rows it had fetched, which made a three-row page sum to
    /// 100% of "total" time by construction; this column is the honest denominator, with no second statement and no
    /// way to drift from the rows. Identical on every row, read once off the first.</para>
    /// <para>#8054: the statement text is joined AFTER the ranking and the cap, in a wrapper over the ranked page, so
    /// only the page's rows look it up. The text store is keyed on (server_id, queryid) with that pair as its PRIMARY
    /// KEY, so the join is one index lookup per returned row and cannot multiply a row, including when one queryid
    /// ranks under two databases: both rows carry the same text. Under the aggregates the store is joined only for
    /// <c>own_entries</c>, the small column the service-statement test reads: in <c>grp</c> for the <c>$5</c> filter,
    /// which runs there before the cap since #10418, and in the final aggregate for <c>is_service_statement</c>. The
    /// text itself is never carried per sample.</para>
    /// <para>#10418: rank first. <c>grp</c> groups the window's rows on the stored <c>delta_total_exec_time_ms</c> alone (six narrow
    /// columns, no <c>LAG</c>), applies HAVING and the <c>$5</c> service filter, and <c>top</c> keeps the first <c>$4</c> keys. The window
    /// total covers every key that passes HAVING and <c>$5</c> and is taken before that cap. <c>in_window</c> and <c>seed</c> then
    /// read only those keys, through a semi-join on
    /// <c>(queryid, database_id)</c> with <c>IS NOT DISTINCT FROM</c>, so the seven <c>LAG</c> differences and the ordered name aggregate
    /// run over the ranked keys' samples and not every sample of the server. The seed still matches its window series with plain
    /// equality, as before, so a NULL <c>database_id</c> series has no seed row, in this read and in the one it replaces. Rows tied
    /// on the rank at the cap are kept or dropped arbitrarily, as they were: the statement never had a tie-break.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row cap — a PARAMETER, bound to the caller's limit by
    /// the page read and to <see cref="PgTopQueriesGridRowCap"/> by the unpaged one.</para>
    /// </summary>
    private static string BuildPgTopQueriesSql(string topCte) =>
        BuildPgTopQueriesSql(topCte, "ranked", """
            ORDER BY SUM(delta_total_exec_time_ms) DESC
            LIMIT $4
            )
            """, "", "ranked");

    private static string BuildPgTopQueriesSql(string topCte, string rankedName, string rankedTail, string finalExtra, string fromRanked) => $"""
        /* #10418: rank first. The rank reads only the stored delta_total_exec_time_ms, which needs no LAG, so the group pass and the cap run
           over six narrow columns of the window's rows, and the keys that survive the cap (top, one row per kept key, with the window total
           over every kept key before the cap) are all the seed, the seven LAG differences and the database-name aggregate below ever read.
           Before this, every stored sample of the server in the window was differenced and sorted to rank 25 keys. HAVING and the $5 service
           filter sit here, before the cap, as they did on the final aggregate. */
        WITH grp AS (
            SELECT
                differenced.queryid AS queryid,
                differenced.database_id AS database_id,
                SUM(differenced.delta_total_exec_time_ms) AS total_ms,
                /* #12244: whether any row of this key carries a cumulative WAL figure above zero. top reduces it to one flag over the keys grp kept. */
                bool_or({WalReportedRowSql}) AS reports_wal
            FROM (SELECT queryid, database_id, user_id, delta_total_exec_time_ms, wal_bytes, wal_records
                  FROM pg_statement_stats
                  WHERE server_id = $1
                  AND   collection_time > $2
                  AND   collection_time <= $3
                  /* #12088: the wait sampler's own sleep is idle time, not load, so it is out of the page and out of the window total
                     ($5 true keeps every other service statement). Per entry, so an application's own pg_sleep stays. in_window and seed
                     carry the same test, so a key's figures never include the sleep. */
                  AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("pg_statement_stats")}) AS differenced
            LEFT JOIN collect.pg_statement_text AS t
                   ON  t.server_id = $1
                   AND t.queryid = differenced.queryid
            GROUP BY differenced.queryid, differenced.database_id
            HAVING SUM(differenced.delta_total_exec_time_ms) > 0
            AND   ($5 OR NOT {IsServiceStatementSql})
        ),
        {topCte}
        /* #12244: the one-row flag WalBytesWindowSql reads. False when no statement of the window carries a WAL figure above zero, which is how a server that accounts none (Aurora) reads. */
        wal_signal AS (
            SELECT coalesce(bool_or(window_reports_wal), false) AS window_reports_wal
            FROM top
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
            /* #10418: only the ranked keys. A semi-join with IS NOT DISTINCT FROM, so a NULL database_id key keeps its rows. */
            AND   EXISTS (SELECT 1 FROM top AS k WHERE k.queryid = p.queryid AND k.database_id IS NOT DISTINCT FROM p.database_id)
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
            AND   EXISTS (SELECT 1 FROM top AS k WHERE k.queryid = p.queryid AND k.database_id IS NOT DISTINCT FROM p.database_id)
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
            /* #3541 A7: the WINDOW's total, not the page's - see the remarks. Computed in top (#10418), a window aggregate over
               the grouped rows before its LIMIT, so it is the same on every row. */
            (SELECT MAX(window_total_exec_time_ms) FROM top) AS window_total_exec_time_ms,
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
        /* #8054: joined here for own_entries alone, the small column is_service_statement reads. The $5 filter and the cap now run in
           grp and top (#10418), which join it the same way. The text column is not referenced under the aggregate, so a stored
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
        ORDER BY ranked.total_exec_time_ms DESC
        LIMIT $4
        """;

    /// <summary>
    /// The top-queries read as it has always run: the window's first <c>$4</c> keys by execution time. $1 server_id, $2/$3 window,
    /// $4 row cap, $5 whether the service's own statements stay in.
    /// </summary>
    public static readonly string PgTopQueriesSql = BuildPgTopQueriesSql("""
        top AS (
            SELECT queryid, database_id, CAST(SUM(total_ms) OVER () AS bigint) AS window_total_exec_time_ms,
                   /* #12244: like the window total, a window aggregate over every key grp kept (rows after the window start, sampler sleep out, execution time above zero, service statements only when $5), taken before the cap, so a writer that is not on the page still counts. */
                   bool_or(reports_wal) OVER () AS window_reports_wal
            FROM grp
            ORDER BY total_ms DESC
            LIMIT $4
        ),
        """);

    /// <summary>
    /// #12273: the same read pinned to one queryid in <c>$6</c> (every database that ran it), for the single-query page. The pin sits
    /// AFTER the window aggregates and BEFORE the cap, so the id is returned even when it ranks below <c>$4</c>, and
    /// <c>window_total_exec_time_ms</c> and the WAL flag stay the whole window's, the same denominator the unpinned page uses.
    /// Its own statement so the unpinned read keeps its plan. The service-statement filter in <c>$5</c> still applies, so a caller
    /// that wants a service statement's own id passes true.
    /// </summary>
    public static readonly string PgTopQueriesPinnedSql = BuildPgTopQueriesSql("""
        top AS (
            SELECT queryid, database_id, window_total_exec_time_ms, window_reports_wal
            FROM (SELECT queryid, database_id, total_ms,
                         CAST(SUM(total_ms) OVER () AS bigint) AS window_total_exec_time_ms,
                         bool_or(reports_wal) OVER () AS window_reports_wal
                  FROM grp) AS windowed
            WHERE queryid = $6
            ORDER BY total_ms DESC
            LIMIT $4
        ),
        """);

    /// <summary>
    /// #12291: the pinned read the single-query page uses, shaped so no more than <c>$4</c> statement rows (and their text) leave the store however many
    /// databases ran the id. $1 server_id, $2/$3 window, $4 row cap, $5 whether service statements stay in, $6 the queryid, $7 the <c>database</c> filter
    /// (NULL keeps every database). <c>top</c> keeps every database of the id with no cap, so the filter and the totals see all of them. <c>ranked_all</c>
    /// is the per-database aggregate with no cap and no text. <c>summary</c> reads it once for the counts and sums over every row (all rows, and the rows
    /// passing the filter), and <c>ranked</c> is the filtered rows cut to <c>$4</c>, so the text is looked up for those rows only. The final select
    /// starts from <c>summary</c> and left-joins the page, so a filter that matches nothing still returns the one summary row, with a NULL queryid.
    /// </summary>
    public static readonly string PgQueryDetailStatementsSql = BuildPgTopQueriesSql("""
        top AS (
            SELECT queryid, database_id, window_total_exec_time_ms, window_reports_wal
            FROM (SELECT queryid, database_id,
                         CAST(SUM(total_ms) OVER () AS bigint) AS window_total_exec_time_ms,
                         bool_or(reports_wal) OVER () AS window_reports_wal
                  FROM grp) AS windowed
            WHERE queryid = $6
        ),
        """, "ranked_all", """
            )
            , summary AS (
                SELECT
                    COUNT(*) AS all_count,
                    coalesce(bool_and(is_service_statement), false) AS all_service,
                    COUNT(*) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS matched_count,
                    CAST(SUM(calls) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_calls,
                    CAST(SUM(total_exec_time_ms) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_total_exec_time_ms,
                    CAST(SUM(rows_returned) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_rows_returned,
                    CAST(SUM(shared_blks_hit) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_shared_blks_hit,
                    CAST(SUM(shared_blks_read) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_shared_blks_read,
                    CAST(SUM(temp_blks_read) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_temp_blks_read,
                    CAST(SUM(temp_blks_written) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_temp_blks_written,
                    CAST(SUM(wal_bytes) FILTER (WHERE ($7::text IS NULL OR database_name = $7)) AS bigint) AS sum_wal_bytes,
                    coalesce((SELECT MAX(window_total_exec_time_ms) FROM top), 0) AS detail_window_total
                FROM ranked_all
            ),
            ranked AS (
                SELECT *
                FROM ranked_all
                WHERE ($7::text IS NULL OR database_name = $7)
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
        List<PgStatementRow> Rows, long WindowTotalExecTimeMs, int AllRowCount, bool AllService, int MatchedCount, PgStatementDetailTotals Totals);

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
        var totals = new PgStatementDetailTotals(0, 0, 0, 0, 0, 0, 0, null);
        await using var command = postgres.CreateCommand(PgQueryDetailStatementsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(true);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(database) ? DBNull.Value : database, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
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

        return new PgQueryDetailStatementsPage(rows, windowTotal, allCount, allService, matchedCount, totals);
    }

    private static PgStatementRow ReadRow(NpgsqlDataReader reader) => new(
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
    /// The unpaged read the WPF Viewer's grid calls: the same statement at the cap it always carried. Kept
    /// with its signature so the Viewer keeps compiling and keeps reading exactly what it read; the window
    /// total the statement now also returns is dropped here because the grid has no column for it.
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
    /// #12273: the paged read pinned to <paramref name="queryId"/> (null reads exactly what the overload above reads). A pinned read
    /// returns that id, one row per database that ran it, even when it ranks below <paramref name="limit"/>, and the page total stays
    /// the whole window's.
    /// </summary>
    public static async Task<PgTopQueriesPage> GetPgTopQueriesPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        bool includeServiceStatements, long? queryId, CancellationToken cancellationToken)
    {
        var rows = new List<PgStatementRow>();
        long windowTotalExecTimeMs = 0;
        var windowReportsWal = true;
        await using var command = postgres.CreateCommand(queryId is null ? PgTopQueriesSql : PgTopQueriesPinnedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then resolves the comparison against these naive
           timestamp columns by converting THEM at the store session's TimeZone - east of UTC every fresh
           row falls out of the window and the read silently returns nothing. Hidden by UTC-hosted test
           stores; found by the round-2 review. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(includeServiceStatements);
        if (queryId is not null)
            command.Parameters.AddWithValue(queryId.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* Same value on every row by construction (OVER () with no partition); reading it on each is
               cheaper than a branch and the last write wins with the same number. */
            windowTotalExecTimeMs = reader.IsDBNull(15) ? 0 : reader.GetInt64(15);
            windowReportsWal = reader.IsDBNull(24) || reader.GetBoolean(24);
            rows.Add(ReadRow(reader));
        }

        return new PgTopQueriesPage(rows, windowTotalExecTimeMs, windowReportsWal);
    }

    /// <summary>
    /// #12050: one statement fingerprint summed across the databases of one server. <c>DatabaseCount</c> is the databases that ran it in the window. The
    /// fastest and slowest mean are over the databases with at least <see cref="PgFingerprintSignal.MinCalls"/> calls (NULL when fewer than two such
    /// databases), so a database that ran it once cannot set the spread.
    /// </summary>
    public sealed record PgFingerprintGroupRow(
        string StatementFingerprint, int DatabaseCount, long Calls, long TotalExecTimeMs, long RowsReturned, double MaxExecTimeMs,
        bool IsServiceStatement, double? FastestMeanMs, double? SlowestMeanMs, string? QueryText);

    /// <summary>The grouped page, the window's whole execution time (every statement, with or without a fingerprint) and the part of it with no fingerprint.</summary>
    public sealed record PgFingerprintGroupPage(List<PgFingerprintGroupRow> Rows, long WindowTotalExecTimeMs, long NoFingerprintExecTimeMs);

    /// <summary>
    /// #12050: the top-queries read grouped by fingerprint. $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the calls a database needs to count in the spread (<see cref="PgFingerprintSignal.MinCalls"/>). Sums the stored deltas only (calls, time,
    /// rows), the same columns the default read sums, so a figure matches the default read's sum over the same queryids. No block or WAL figures:
    /// those need the per-series differencing the default read does. Statements with no fingerprint rank in no row. <c>window_total_exec_time_ms</c> is
    /// the whole window and <c>no_fingerprint_exec_time_ms</c> the part of it with no fingerprint. The statement text is one primary key lookup per
    /// returned row, through a queryid the group carries.
    /// </summary>
    public const string PgTopFingerprintsSql = $"""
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
                  AND   collection_time <= $3) AS differenced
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
            ORDER BY SUM(total_ms) DESC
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
        ORDER BY grouped.total_exec_time_ms DESC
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
    /// #4677: the eviction passes the window recorded. The collector renders <c>statements_dealloc=N</c> onto the
    /// <c>collection_log.error_message</c> of each run that knew the counter (0 means known, none), after the host
    /// note and a space or semicolon, so the pattern anchors on the start or one of those two characters. The
    /// label comes from <see cref="ServerEpoch.StatementsDeallocMeasurement"/> by concatenation. <c>known</c> is
    /// whether any run in the window carried the label; the sum is NULL when none did. $1 server_id, $2/$3 window
    /// (naive UTC).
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
    /// #8075: whether an unknown counter is explained by the Aurora native path. The registry's engine kind for the server
    /// (<see cref="MonitoredEngineKind"/> token), whether the extension inventory (<c>pg_extension_availability</c>) has
    /// ever listed <c>pg_stat_statements</c> for it, and whether the latest row of any database it saw has the extension
    /// created (<c>installed</c> or <c>outdated</c>). The inventory runs per database and does not mark the one the
    /// statements collector connects to, so "created in no database" is the condition that is known, and "created
    /// somewhere" makes no claim about the collector's database. $1 server_id.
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

    /// <summary>What the window's collection runs recorded about pg_stat_statements evictions.</summary>
    /// <param name="Known">True when at least one run in the window observed the counter. False means unknown, never zero.</param>
    /// <param name="EvictionPasses">Eviction passes in the window; null when <paramref name="Known"/> is false.</param>
    /// <param name="MaxEntries">The latest recorded pg_stat_statements.max, or null when not recorded.</param>
    /// <param name="AuroraWithoutExtension">#8075: true when the counter is unknown, the registry says the target is Aurora,
    /// and the latest extension inventory shows pg_stat_statements created in no database it saw. The collector reads
    /// aurora_stat_statements() there, which needs no extension, so the counter's view (pg_stat_statements_info) is what the
    /// missing extension costs. False when the counter is known, the engine is not Aurora, there is no inventory, or the
    /// inventory shows the extension created somewhere, where no claim about the collector's database can be made.</param>
    public sealed record PgEvictionInfo(bool Known, long? EvictionPasses, long? MaxEntries, bool AuroraWithoutExtension = false);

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
        if (!known)
        {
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

        return new PgEvictionInfo(known, passes, max, auroraWithoutExtension);
    }
}
