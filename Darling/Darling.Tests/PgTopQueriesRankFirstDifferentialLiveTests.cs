/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test seeds its own scratch database, so nothing here shares rows with another test. */

/// <summary>
/// #10418 differential: <c>get_pg_top_queries</c> now ranks on the stored deltas first and differences only the ranked keys' samples
/// (a semi-join on <c>(queryid, database_id)</c>). This class runs the statement it replaced, kept below verbatim, and the product's
/// own statement over one seed and compares every column of every row, in order. The seed holds noise keys that the cap cuts off and the
/// cases a rank-first rewrite can get wrong: a series whose seed row sits before the window (and one whose seed is past the lookback),
/// a counter reset inside the window, a NULL database_id, one queryid in three databases and two users, the service filter before the
/// cap, a zero-total key, rows past the window's end, and a NULL storage, cache and WAL source. Delete this class after the next release.
/// </summary>
public sealed class PgTopQueriesRankFirstDifferentialLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the get_pg_top_queries rank-first differential test.";
    private const int ServerId = 10418;

    private static readonly DateTime End = HourOf(LiveClock.NowNotAfterReal());
    private static readonly DateTime Start168 = End - TimeSpan.FromHours(168);

    private static DateTime HourOf(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified);

    // The window's WAL aggregate as the replaced statement spliced it, before the server-wide flag (#12244). The seed holds WAL figures above zero, so the flag is on.
    private const string WalBytesWindowSql =
        "CASE WHEN COUNT(raw_wal_bytes) = 0 THEN NULL ELSE CAST(coalesce(SUM(d_wal_bytes), 0) AS bigint) END";
    private const string SeedLookbackSql = DarlingPgStatementReader.SeedLookbackSql;

    // The product's statement without its last column, the page-level WAL flag (#12244) the replaced statement has no counterpart for,
    // ordered by the product's own final ORDER BY so the comparison does not lean on the order a subquery happens to return.
    private static readonly string NewPgTopQueriesSql =
        "SELECT queryid, database_id, calls, total_exec_time_ms, rows_returned, max_exec_time_ms, shared_blks_hit, shared_blks_read, "
        + "storage_blks_read, orcache_blks_hit, temp_blks_read, temp_blks_written, wal_bytes, max_exec_peakmem_bytes, query_text, "
        + "window_total_exec_time_ms, is_service_statement, database_name, jit_time_ms, jit_functions, stddev_exec_time_ms, "
        + "mean_exec_time_ms, jit_measured_exec_time_ms, statement_fingerprint FROM ("
        + DarlingPgStatementReader.PgTopQueriesSql + ") AS product ORDER BY total_exec_time_ms DESC";

    // Copied from the product's private constant, which the old statement spliced in.
    private const string IsServiceStatementSql =
        "coalesce(bool_and(coalesce(jsonb_contains(t.own_entries, "
        + "jsonb_build_array(jsonb_build_object('u', differenced.user_id, 'd', differenced.database_id))), false)) "
        + "FILTER (WHERE delta_total_exec_time_ms > 0), false)";

    /// <summary>The statement before #10418 (PR for issue 10418), from <c>git show 9cd86fb8c:Darling/PerformanceMonitor.Darling.Storage/DarlingPgStatementReader.cs</c>:
    /// every sample of the window is differenced before the rank.</summary>
    private static readonly string OldPgTopQueriesSql = $"""
        WITH in_window AS (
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
                wal_bytes
            FROM pg_statement_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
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
                p.wal_bytes
            FROM pg_statement_stats AS p
            WHERE p.server_id = $1
            AND   p.collection_time <= $2
            AND   p.collection_time >= $2 - {SeedLookbackSql}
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
                CASE WHEN delta_calls = calls THEN wal_bytes         WHEN delta_calls = 0 THEN 0 ELSE GREATEST(wal_bytes         - LAG(wal_bytes)         OVER series, 0) END AS d_wal_bytes
            FROM (SELECT * FROM in_window UNION ALL SELECT * FROM seed) AS samples
            WINDOW series AS (
                PARTITION BY queryid, database_id, user_id, toplevel
                ORDER BY collection_time
            )
        ),
        /* #8054: the ranked page, every figure a caller reads except the text. The text is joined onto these rows
           below, after the ORDER BY and the LIMIT, so the store is read once per returned row and never per sample. */
        ranked AS (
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
            /* #3541 A7: the WINDOW's total, not the page's - see the remarks. Window aggregate over the
               grouped rows, so it is evaluated before LIMIT and is the same on every row. */
            CAST(SUM(SUM(delta_total_exec_time_ms)) OVER () AS bigint) AS window_total_exec_time_ms,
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
        /* #8054: joined here for own_entries alone, the small column the $5 filter in HAVING reads before the cap. The text
           column is not referenced under the aggregate, so a stored statement's text is never fetched per sample. */
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid = differenced.queryid
        /* #7909: the seed rows are the baseline for the first in-window sample and are not samples of the window. */
        WHERE differenced.collection_time > $2
        GROUP BY differenced.queryid, database_id
        HAVING SUM(delta_total_exec_time_ms) > 0
        /* $5 = include the service's own statements. Change Watch passes false, so the sampler cannot take one of its top-N slots (#7567). */
        AND   ($5 OR NOT {IsServiceStatementSql})
        ORDER BY SUM(delta_total_exec_time_ms) DESC
        LIMIT $4
        )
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
            /* #12054: the five columns the product's statement returns after this one was written. The seed carries no JIT time, JIT functions or
               deviation, so the product's statement reads them as NULL, and the old one is given the same five trailing NULLs. */
            CAST(NULL AS double precision) AS jit_time_ms,
            CAST(NULL AS bigint) AS jit_functions,
            CAST(NULL AS double precision) AS stddev_exec_time_ms,
            CAST(NULL AS double precision) AS mean_exec_time_ms,
            CAST(NULL AS bigint) AS jit_measured_exec_time_ms,
            /* #12050: the one column added to the old text, so the two statements still return the same columns. */
            txt.statement_fingerprint::text AS statement_fingerprint
        FROM ranked
        LEFT JOIN collect.pg_statement_text AS txt
               ON  txt.server_id = $1
               AND txt.queryid = ranked.queryid
        ORDER BY ranked.total_exec_time_ms DESC
        LIMIT $4
        """;

    private static object?[] Args(DateTime start, DateTime end, int limit, bool includeService = true) =>
        [ServerId, start, end, limit, includeService];

    // ---------------------------------------------------------------- the tests

    [Fact]
    public async Task APlain168HourWindowAndAnAsOfWindow_ReturnTheRowsTheOldStatementDid()
    {
        await RunAsync(seedFull: true, async (connection, dataSource, ct) =>
        {
            var plain = Args(Start168, End, 25);
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(connection, OldPgTopQueriesSql, NewPgTopQueriesSql, plain, cancellationToken: ct));

            /* An as_of window ends 30 hours back, so the newest bulk samples fall out and the seed lookup reaches into rows the plain window reads. */
            var asOf = Args(End - TimeSpan.FromHours(198), End - TimeSpan.FromHours(30), 25);
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(connection, OldPgTopQueriesSql, NewPgTopQueriesSql, asOf, cancellationToken: ct));

            Assert.True(await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(End - TimeSpan.FromHours(42), End, 25), cancellationToken: ct) > 0);

            /* A cap past every key, and the service filter before the cap (the service statement ranks first with it, and is gone without it). */
            Assert.True(await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 500), cancellationToken: ct) > 25);
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 25, includeService: false), cancellationToken: ct));

            /* An empty window and a window that holds only one sample. */
            Assert.Equal(0, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(End + TimeSpan.FromDays(2), End + TimeSpan.FromDays(3), 25), cancellationToken: ct));
            var oneSample = Start168 + TimeSpan.FromHours(60);
            Assert.True(await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(oneSample - TimeSpan.FromMinutes(1), oneSample, 25), cancellationToken: ct) >= 1);

            /* The product reader returns the service statement with the filter off and leaves it out, and out of the window total, with it on. */
            var all = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, includeServiceStatements: true, ct);
            var noService = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, includeServiceStatements: false, ct);
            Assert.Equal(81, all.Rows[0].QueryId);
            Assert.DoesNotContain(noService.Rows, r => r.QueryId == 81);
            Assert.Equal(all.WindowTotalExecTimeMs - 9_000_000, noService.WindowTotalExecTimeMs);
        });
    }

    [Fact]
    public async Task RowsTiedOnTheRankAtTheLimitsEdge_AreKeptWholeAndTheWindowTotalIsTheSame()
    {
        await RunAsync(seedFull: false, async (connection, _, ct) =>
        {
            var seeder = new Seeder(connection, ct);
            /* Three distinct leaders, six keys tied on 5000, three distinct trailers. Limit 6 cuts the tie group in the middle. */
            var totals = new Dictionary<long, long>
            {
                [2001] = 90_000, [2002] = 80_000, [2003] = 70_000,
                [2004] = 5_000, [2005] = 5_000, [2006] = 5_000, [2007] = 5_000, [2008] = 5_000, [2009] = 5_000,
                [2010] = 3_000, [2011] = 2_000, [2012] = 1_000,
            };
            foreach (var (queryId, total) in totals)
            {
                await seeder.RowAsync(queryId, 1, Start168 + TimeSpan.FromHours(20), calls: 20, deltaCalls: 20, deltaMs: total / 2, hit: 500 + queryId, read: 50 + queryId);
                await seeder.RowAsync(queryId, 1, Start168 + TimeSpan.FromHours(30), calls: 30, deltaCalls: 10, deltaMs: total - (total / 2), hit: 900 + queryId, read: 90 + queryId);
            }

            var args = Args(Start168, End, 6);
            var oldRows = await ReadAsync(connection, OldPgTopQueriesSql, args, ct);
            var newRows = await ReadAsync(connection, NewPgTopQueriesSql, args, ct);
            var everyOldRow = (await ReadAsync(connection, OldPgTopQueriesSql, Args(Start168, End, 100), ct)).ToDictionary(r => (long)r[0]!, Format);

            Assert.Equal(6, oldRows.Count);
            Assert.Equal(6, newRows.Count);
            Assert.Equal(oldRows.Take(3).Select(Format), newRows.Take(3).Select(Format));
            Assert.Equal(new long[] { 2001, 2002, 2003 }, newRows.Take(3).Select(r => (long)r[0]!));
            /* The three tied rows the cap keeps may be any three of the six, and each is the row the old statement computes for that key. */
            var tied = newRows.Skip(3).Select(r => (long)r[0]!).ToArray();
            Assert.Equal(3, tied.Distinct().Count());
            Assert.All(tied, q => Assert.InRange(q, 2004, 2009));
            foreach (var row in newRows)
            {
                Assert.Equal(everyOldRow[(long)row[0]!], Format(row));
            }

            /* The window total counts every kept key before the cap, ties included, on both. */
            Assert.Equal(oldRows[0][15], newRows[0][15]);
            Assert.Equal(90_000L + 80_000 + 70_000 + (6 * 5_000) + 3_000 + 2_000 + 1_000, (long)newRows[0][15]!);

            /* Under a cap that holds every key the two agree as sets, since the tie group's order is not fixed. */
            Assert.Equal(12, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 100),
                new StoreDifferentialOptions { Unordered = true }, ct));
        });
    }

    [Fact]
    public async Task ANullDatabaseId_KeepsItsSamplesAndRanksWithTheTotalsTheOldStatementGave()
    {
        await RunAsync(seedFull: true, async (connection, dataSource, ct) =>
        {
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 25), cancellationToken: ct));

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, ct);
            var nullDb = page.Rows.Single(r => r.QueryId == 61);
            Assert.Equal(0, nullDb.DatabaseId);
            Assert.Equal(5_400_000, nullDb.TotalExecTimeMs);
            Assert.Equal(30, nullDb.Calls);
            Assert.Contains(page.Rows, r => r.QueryId == 62);
        });
    }

    [Fact]
    public async Task ASeriesWhoseSeedRowSitsBeforeTheWindow_IsDifferencedAgainstThatRowAndNotAgainstOneBeyondTheLookback()
    {
        await RunAsync(seedFull: true, async (connection, dataSource, ct) =>
        {
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 25), cancellationToken: ct));

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, ct);

            /* 41: the newest row before the window (read 1000, not the older 700) is the baseline: 1400 - 1000, then 1900 - 1400. */
            var twoSamples = page.Rows.Single(r => r.QueryId == 41);
            Assert.Equal(900, twoSamples.SharedBlocksRead);
            Assert.Equal(1000, twoSamples.SharedBlocksHit);

            /* 42: one in-window sample, differenced against the row 20 hours before the window. */
            Assert.Equal(250, page.Rows.Single(r => r.QueryId == 42).SharedBlocksRead);

            /* 43: its previous row is 30 hours before the window, past the one-day lookback, so the sample has no baseline and reads 0. */
            Assert.Equal(0, page.Rows.Single(r => r.QueryId == 43).SharedBlocksRead);
        });
    }

    [Fact]
    public async Task ACounterResetInsideTheWindow_DropsOnlyTheResetInterval()
    {
        await RunAsync(seedFull: true, async (connection, dataSource, ct) =>
        {
            Assert.Equal(25, await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, 25), cancellationToken: ct));

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, ct);

            /* 5000 (first sighting, credited whole) + 1000 + 0 (6000 down to 300 is the reset, clamped) + 500. */
            Assert.Equal(6_500, page.Rows.Single(r => r.QueryId == 51).SharedBlocksRead);
            Assert.Equal(4_000_000, page.Rows.Single(r => r.QueryId == 51).TotalExecTimeMs);
        });
    }

    [Fact]
    public async Task OneQueryIdInThreeDatabases_RanksPerDatabaseAtEveryCap()
    {
        await RunAsync(seedFull: true, async (connection, dataSource, ct) =>
        {
            /* The cap cuts between the keys of one queryid (6, 8, 10 rows keep db 1 and db 2 of queryid 71, then more) and past all of them. */
            foreach (var limit in new[] { 1, 2, 3, 5, 8, 10, 14, 25, 100 })
            {
                await StoreQueryDifferential.AssertSameRowsAsync(
                    connection, OldPgTopQueriesSql, NewPgTopQueriesSql, Args(Start168, End, limit), cancellationToken: ct);
            }

            var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(dataSource, ServerId, Start168, End, 25, ct);
            var rows71 = page.Rows.Where(r => r.QueryId == 71).OrderBy(r => r.DatabaseId).ToArray();
            Assert.Equal(new long[] { 1, 2 }, rows71.Select(r => r.DatabaseId));
            /* db 1 is two series (two users) of one key: 6_000_000 and 500_000 add. db 3 holds 500 ms and ranks past the cap. */
            Assert.Equal(6_500_000, rows71[0].TotalExecTimeMs);
            Assert.Equal(1_200_000, rows71[1].TotalExecTimeMs);
        });
    }

    // ---------------------------------------------------------------- the seed

    private static async Task RunAsync(bool seedFull, Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "pg-rank-first-differential", ct);
            if (seedFull)
            {
                await SeedFullAsync(connection, ct);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, dataSource, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task SeedFullAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var s = new Seeder(connection, ct);
        var h = (Func<double, TimeSpan>)TimeSpan.FromHours;

        /* Noise: 40 keys with 2 to 5 samples each, spread over 200 hours, distinct totals under 200000 ms, so the cap cuts among them. */
        await s.BulkAsync(40, End - h(200), End - TimeSpan.FromMinutes(5));

        /* 41: two rows before the window (the newer is the baseline), two in it. */
        await s.RowAsync(41, 7, Start168 - h(20), calls: 40, deltaCalls: 40, deltaMs: 10, hit: 1500, read: 700);
        await s.RowAsync(41, 7, Start168 - h(5), calls: 50, deltaCalls: 10, deltaMs: 10, hit: 2000, read: 1000);
        await s.RowAsync(41, 7, Start168 + h(10), calls: 60, deltaCalls: 10, deltaMs: 3_000_000, hit: 2600, read: 1400);
        await s.RowAsync(41, 7, Start168 + h(40), calls: 70, deltaCalls: 10, deltaMs: 2_000_010, hit: 3000, read: 1900);
        /* 42: one sample in the window, its baseline 20 hours before it. 43: its previous row is past the one-day lookback. */
        await s.RowAsync(42, 7, Start168 - h(20), calls: 50, deltaCalls: 50, deltaMs: 10, hit: 100, read: 100);
        await s.RowAsync(42, 7, Start168 + h(60), calls: 55, deltaCalls: 5, deltaMs: 2_500_000, hit: 160, read: 350);
        await s.RowAsync(43, 7, Start168 - h(30), calls: 90, deltaCalls: 90, deltaMs: 10, hit: 100, read: 100);
        await s.RowAsync(43, 7, Start168 + h(80), calls: 100, deltaCalls: 5, deltaMs: 1_500_000, hit: 200, read: 900);
        /* 51: a first sighting credited whole, two intervals, a reset (read falls from 6000 to 300), one more interval. */
        await s.RowAsync(51, 3, Start168 + h(20), calls: 100, deltaCalls: 100, deltaMs: 1_000_000, hit: 100, read: 5000);
        await s.RowAsync(51, 3, Start168 + h(30), calls: 110, deltaCalls: 10, deltaMs: 1_000_000, hit: 200, read: 6000);
        await s.RowAsync(51, 3, Start168 + h(40), calls: 120, deltaCalls: 10, deltaMs: 1_000_000, hit: 50, read: 300);
        await s.RowAsync(51, 3, Start168 + h(50), calls: 130, deltaCalls: 10, deltaMs: 1_000_000, hit: 150, read: 800);
        /* 61 and 62: NULL database_id. 61 has a row before the window, which the old read never used as a baseline for a NULL database. */
        await s.RowAsync(61, null, Start168 - h(3), calls: 5, deltaCalls: 5, deltaMs: 10, hit: 10, read: 50);
        await s.RowAsync(61, null, Start168 + h(15), calls: 15, deltaCalls: 10, deltaMs: 1_800_000, hit: 40, read: 100);
        await s.RowAsync(61, null, Start168 + h(25), calls: 20, deltaCalls: 10, deltaMs: 1_800_000, hit: 90, read: 250);
        await s.RowAsync(61, null, Start168 + h(35), calls: 30, deltaCalls: 10, deltaMs: 1_800_000, hit: 120, read: 400);
        await s.RowAsync(62, null, Start168 + h(15), calls: 10, deltaCalls: 10, deltaMs: 300_000, hit: 40, read: 100, user: 11, full: false);
        await s.RowAsync(62, null, Start168 + h(95), calls: 18, deltaCalls: 8, deltaMs: 400_000, hit: 90, read: 150, user: 11, full: false);
        /* 71: one queryid in three databases, and in db 1 under two users. */
        await s.RowAsync(71, 1, Start168 + h(12), calls: 30, deltaCalls: 30, deltaMs: 3_000_000, hit: 300, read: 30);
        await s.RowAsync(71, 1, Start168 + h(22), calls: 60, deltaCalls: 30, deltaMs: 3_000_000, hit: 800, read: 90);
        await s.RowAsync(71, 1, Start168 + h(32), calls: 12, deltaCalls: 12, deltaMs: 200_000, hit: 40, read: 4, user: 11);
        await s.RowAsync(71, 1, Start168 + h(42), calls: 20, deltaCalls: 8, deltaMs: 300_000, hit: 90, read: 9, user: 11);
        await s.RowAsync(71, 2, Start168 + h(12), calls: 10, deltaCalls: 10, deltaMs: 700_000, hit: 100, read: 11);
        await s.RowAsync(71, 2, Start168 + h(52), calls: 17, deltaCalls: 7, deltaMs: 500_000, hit: 160, read: 21);
        await s.RowAsync(71, 3, Start168 + h(12), calls: 3, deltaCalls: 3, deltaMs: 500, hit: 10, read: 1);
        /* 81: the monitoring service's own statement, the heaviest, named in the text store. */
        await s.RowAsync(81, 1, Start168 + h(14), calls: 100, deltaCalls: 100, deltaMs: 4_500_000, hit: 1000, read: 100);
        await s.RowAsync(81, 1, Start168 + h(24), calls: 200, deltaCalls: 100, deltaMs: 4_500_000, hit: 2000, read: 200);
        /* 91: a key whose window total is 0 (the HAVING). 92: only after the window's end. 93: only before its start. */
        await s.RowAsync(91, 1, Start168 + h(14), calls: 5, deltaCalls: 5, deltaMs: 0, hit: 10, read: 1);
        await s.RowAsync(92, 1, End + h(1), calls: 5, deltaCalls: 5, deltaMs: 99_000_000, hit: 10, read: 1);
        await s.RowAsync(93, 1, Start168 - h(1), calls: 5, deltaCalls: 5, deltaMs: 99_000_000, hit: 10, read: 1);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, statement_fingerprint) VALUES ($1, 81, 'SELECT service', $2, $2, NULL), ($1, 41, 'SELECT widget', $2, $2, 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')",
            ServerId, DarlingMcpTestData.Naive(End));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_statement_text SET own_entries = '[{\"u\":10,\"d\":1}]'::jsonb WHERE server_id = $1 AND queryid = 81", ServerId);
    }

    /// <summary>Plants <c>pg_statement_stats</c> rows with every counter under the test's control.</summary>
    private sealed class Seeder(NpgsqlConnection connection, CancellationToken ct)
    {
        private long _collectionId = 1;

        /// <param name="full">False seeds the three Aurora-only columns and WAL as NULL, the shape of a source that never reported them.</param>
        public Task RowAsync(
            long queryId, long? databaseId, DateTime at, long calls, long deltaCalls, long deltaMs, long hit, long read,
            long user = 10, bool full = true, long temp = 0, string? databaseName = null) =>
            DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned,
     shared_blks_hit, shared_blks_read, storage_blks_read, orcache_blks_hit,
     temp_blks_read, temp_blks_written, wal_bytes, max_exec_peakmem_bytes,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ($1, $2, $3, 'pg-rank-first-differential', $4, $5, $6, TRUE,
        $7, $8, $9, $10,
        $11, $12, $13, $14,
        $15, $16, $17, $18,
        $19, $20, $21, $22)",
                _collectionId++, DarlingMcpTestData.Naive(at), ServerId, queryId, databaseId, user,
                calls, (double)deltaMs, (double)deltaMs / Math.Max(deltaCalls, 1), calls * 2,
                hit, read, full ? read / 2 : (long?)null, full ? hit / 3 : (long?)null,
                temp, temp / 2, full ? read * 8 : (long?)null, full ? (queryId % 7) * 1024 : (long?)null,
                deltaCalls, deltaMs, deltaCalls * 2, databaseName);

        /// <summary>Noise keys 1001 up: deterministic, with credited first samples, an unmeasured interval and a reset now and then.</summary>
        public async Task BulkAsync(int keys, DateTime first, DateTime last)
        {
            var seenTotals = new HashSet<long>();
            for (var q = 1; q <= keys; q++)
            {
                var rng = new Random(10418 + q);
                var samples = rng.Next(2, 6);
                var span = (last - first).Ticks;
                var times = Enumerable.Range(0, samples).Select(_ => first.AddTicks((long)(rng.NextDouble() * span))).OrderBy(t => t).ToArray();
                var db = q % 5 == 0 ? (long?)null : 1 + (q % 3);
                var total = 0L;
                var rows = new List<(DateTime At, long Calls, long DeltaCalls, long Ms, long Hit, long Read)>();
                for (var i = 0; i < samples; i++)
                {
                    var calls = (100L * q) + (10 * i);
                    var deltaCalls = i == 0 && q % 3 == 0 ? calls : (i == 2 && q % 4 == 0 ? 0 : 10);
                    var ms = (1000L * (keys - q + 1)) + i;
                    var hit = (500L * q) + (37 * i * q);
                    var read = (1000L * q) + (53 * i * q);
                    if (i == 3 && q % 3 == 1)
                    {
                        read = 7;
                    }

                    total += ms;
                    rows.Add((times[i], calls, deltaCalls, ms, hit, read));
                }

                /* Distinct totals, so the rank has no ties and the rows compare in order. */
                while (!seenTotals.Add(total))
                {
                    var tail = rows[^1];
                    rows[^1] = tail with { Ms = tail.Ms + 1 };
                    total++;
                }

                foreach (var r in rows)
                {
                    await RowAsync(1000 + q, db, r.At, r.Calls, r.DeltaCalls, r.Ms, r.Hit, r.Read, user: 10 + (q % 2), full: q % 7 != 0,
                        databaseName: q % 4 == 0 ? null : "db" + db);
                }
            }
        }
    }

    // ---------------------------------------------------------------- reading

    private static async Task<List<object?[]>> ReadAsync(NpgsqlConnection connection, string sql, object?[] parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<object?[]>();
        while (await reader.ReadAsync(ct))
        {
            var row = new object?[reader.FieldCount];
            for (var i = 0; i < row.Length; i++)
            {
                row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(row);
        }

        return rows;
    }

    private static string Format(object?[] row) =>
        string.Join("|", row.Select(v => v is null ? "NULL" : Convert.ToString(v, CultureInfo.InvariantCulture)));
}
