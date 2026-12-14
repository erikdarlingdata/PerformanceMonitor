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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10565: the Query Store aborts split read (<c>DarlingQueryStoreAbortsReader.TableSplitSql</c>) fetches the rows of the (database, query id)
/// pairs with a failed run only, on a real store. 40 databases of 50 queries each run every hour of the window, one pair per database also
/// has Aborted runs (a different query id in each database, and a NULL-start run among them), and one more pair has Exception runs only, under
/// another plan than its Regular runs. So the window holds <c>40 * 50 * 23</c> Regular rows and the failing pairs about 1,200 rows, and a pairs
/// filter that matched the query id alone would fetch every database's rows of those 41 query ids.
/// The read must return the rows of the one-floor statement (<c>TableSql</c>, which reads every row of the window) and its scans of the wide
/// table must fetch under 5,000 rows, where reading every row of the window fetches over 46,000.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own
   database through ScratchPostgres and works entirely inside it, so it cannot race live collection. */
public sealed class QueryStoreAbortsFailingPairsLiveTests
{
    private const string Wide = "collect.query_store_interval_wide";
    private const int ServerId = 10565;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheAbortsSplitRead_FetchesOnlyTheFailingPairsRows_AndReturnsTheRowsOfItsOneFloorRead()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10565 live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT h + interval '1 hour', {ServerId}, 'db' || d, q, CASE WHEN t.typ = 'Exception' THEN 1000 + q ELSE q END, t.typ,
       h + interval '10 minutes', h + interval '50 minutes', repeat('x', 400), 10 + q, 1000 + q, hh, h
FROM generate_series(1, 40) AS d, generate_series(1, 50) AS q, generate_series(0, 22) AS hh
CROSS JOIN LATERAL (SELECT timestamp '{Ts(start)}' + hh * interval '1 hour' AS h) AS x
CROSS JOIN LATERAL (SELECT 'Regular' AS typ
                    UNION ALL SELECT 'Aborted' WHERE q = 51 - d AND hh % 4 = 0
                    UNION ALL SELECT 'Exception' WHERE d = 2 AND q = 10 AND hh % 6 = 0) AS t;

INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES (timestamp '{Ts(start)}' + interval '30 minutes', {ServerId}, 'db1', 50, 50, 'Aborted', timestamp '{Ts(start)}' - interval '5 hours',
        timestamp '{Ts(start)}' - interval '4 hours', 'select 1', 7, 5000, -1, NULL);"), ct);
        foreach (var spec in QueryStoreBackgroundIndexes.All)
        {
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        }

        await ExecAsync(connection, $"ANALYZE {Wide}", ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));

        var oneFloor = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSql, end, ct);
        var split = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.Equal(41, oneFloor.Count);
        /* db1's failing pair: 23 Regular runs of 60, six Aborted runs of 60 and the NULL-start Aborted row's 7, so the NULL-start arm is in the count. */
        Assert.Contains(oneFloor, row => row.StartsWith("db1|50|NULL|1380|367|", StringComparison.Ordinal));
        /* db2's Exception-only pair: its Exception rows carry another plan than its Regular rows, and the pair keeps both. */
        Assert.Contains(oneFloor, row => row.StartsWith("db2|10|NULL|460|0|80|540|", StringComparison.Ordinal));
        Assert.Equal(oneFloor, split);

        var fetched = await WideRowsFetchedAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.True(fetched < 5000, $"the aborts split read must fetch only the failing pairs' rows of the wide table; it fetched {fetched}");
    }

    /// <summary>
    /// The split read's pairs filter is an <c>IN</c>, which a NULL database name or query id never passes, so the NULL-key arm is what keeps
    /// those pairs. One pair with a NULL query id and one with a NULL database name, each with Regular and Aborted runs, must come back from the
    /// split read exactly as the one-floor statement returns them, beside a pair with both keys set.
    /// </summary>
    [Fact]
    public async Task TheAbortsSplitRead_KeepsThePairsWithANullDatabaseOrQueryId()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10565 live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-24);

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT x.h + interval '1 hour', {ServerId}, k.db, k.q, 1, t.typ, x.h + interval '10 minutes', x.h + interval '50 minutes',
       'select 1', t.runs, 2000, 5, x.h
FROM (SELECT timestamp '{Ts(start)}' + interval '5 hours' AS h) AS x
CROSS JOIN (VALUES ('db1'::text, 1::bigint), ('db1'::text, NULL::bigint), (NULL::text, 2::bigint)) AS k(db, q)
CROSS JOIN (VALUES ('Regular', 20), ('Aborted', 3)) AS t(typ, runs);"), ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var oneFloor = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSql, end, ct);
        var split = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct);
        Assert.Equal(3, oneFloor.Count);
        Assert.Contains(oneFloor, row => row.StartsWith("db1|1|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Contains(oneFloor, row => row.StartsWith("db1|NULL|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Contains(oneFloor, row => row.StartsWith("NULL|2|NULL|20|3|0|23|", StringComparison.Ordinal));
        Assert.Equal(oneFloor, split);
    }

    /// <summary>
    /// #11472: the split statement before its two phases. Its <c>failing</c> pass finds the pairs with a non-Regular row and its <c>deduped</c>
    /// reads every row of those pairs, so it returns the rows of every pair with a failed run. The two-phase statement must return its rows.
    /// </summary>
    private static readonly string ReferenceSplitSql = $$"""
        WITH failing AS MATERIALIZED (
            SELECT DISTINCT database_name AS failing_database_name, query_id AS failing_query_id
            FROM (
        {{QueryStoreIntervalWide.IntervalStartSplitSql(
            "database_name, query_id",
            "            AND   ($5::text[] IS NULL OR database_name = ANY($5))\n            AND   " + QueryStoreRegressionBaseline.NonRegularPredicate)}}
            ) AS f
        ),
        deduped AS (
        {{QueryStoreIntervalWide.IntervalStartSplitSql(
            "database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time, 1 AS rn",
            "            AND   ($5::text[] IS NULL OR database_name = ANY($5))\n            AND   (database_name, query_id) IN (SELECT failing_database_name, failing_query_id FROM failing)")}}
            UNION ALL
            SELECT
                database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time, 1 AS rn
            FROM query_store_interval_wide
            WHERE EXISTS (SELECT 1 FROM failing WHERE failing_database_name IS NULL OR failing_query_id IS NULL)
            AND   server_id = $1
            AND   (database_name IS NULL OR query_id IS NULL)
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        ),
        """ + "\n" + DarlingQueryStoreAbortsReader.Tail;

    /// <summary>One seeded Query Store row: <c>Hour</c> is the interval's start in hours after the window start, and <c>NullStart</c> leaves
    /// <c>interval_start_time_utc</c> NULL so the row is placed by its <c>collection_time</c>, the second arm's rows.</summary>
    private readonly record struct Seed(string? Db, long? Query, string? Hash, string Type, long Runs, int Hour = 1, bool NullStart = false);

    private static string Lit(string? value) => value is null ? "NULL" : "'" + value + "'";

    private static async Task SeedRowsAsync(NpgsqlConnection connection, DateTime start, IEnumerable<Seed> seeds, CancellationToken ct)
    {
        var values = new List<string>();
        var interval = 0;
        foreach (var seed in seeds)
        {
            interval++;
            var h = $"(timestamp '{Ts(start)}' + interval '{seed.Hour} hours')";
            var query = seed.Query is { } id ? id.ToString(CultureInfo.InvariantCulture) : "NULL";
            var startValue = seed.NullStart ? "NULL" : h;
            values.Add(string.Create(CultureInfo.InvariantCulture,
                $"({h} + interval '1 hour', {ServerId}, {Lit(seed.Db)}, {query}, {Lit(seed.Hash)}, 1, '{seed.Type}', {h} + interval '10 minutes', {h} + interval '50 minutes', NULL, {seed.Runs}, {1000 + seed.Hour}, {interval}, {startValue})"));
        }

        var joined = string.Join(",\n", values);
        await ExecAsync(connection, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, query_hash, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES {joined};", ct);
    }

    private static async Task RunStoreAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11472 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, LiveClock.AnchoredEnd(), ct);
    }

    /// <summary>Reads the shipped statement and the reference at each limit and asserts every column of every row is equal.
    /// Returns the shipped rows at <paramref name="limits"/>' first value.</summary>
    private static async Task<List<string>> AssertSameRowsAsync(
        NpgsqlConnection connection, DateTime end, DatabaseFilter filter, CancellationToken ct, params int[] limits)
    {
        List<string>? first = null;
        foreach (var limit in limits)
        {
            var reference = await RunAbortsAsync(connection, ReferenceSplitSql, end, ct, limit, filter);
            var shipped = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, limit, filter);
            Assert.Equal(reference, shipped);
            first ??= shipped;
        }

        return first!;
    }

    private static List<string> QueryIds(List<string> rows) => rows.Select(r => r.Split('|')[1]).ToList();

    /// <summary>
    /// More pairs than the limit, each with a different failed-run count, a Regular row per pair and a NULL-start row among the failing and the kept
    /// ones. The threshold cuts the pairs below the page, and the page equals the reference at limits 1, 3 and above the group count.
    /// </summary>
    [Fact]
    public Task TheTwoPhaseRead_ReturnsTheReferencesRows_AtEveryLimit_WhenThereAreMorePairsThanThePage() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>();
        for (var q = 1; q <= 12; q++)
        {
            seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 100 + q, 2));
            seeds.Add(new Seed("Sales", q, "0xH" + q, q % 2 == 0 ? "Aborted" : "Exception", q, 3));
        }

        /* NULL-start rows: a kept pair (11) and a low pair (2) each get a NULL-start failed row, and the kept one a NULL-start Regular row. */
        seeds.Add(new Seed("Sales", 11, "0xH11", "Aborted", 4, 5, NullStart: true));
        seeds.Add(new Seed("Sales", 11, "0xH11", "Regular", 40, 6, NullStart: true));
        seeds.Add(new Seed("Sales", 2, "0xH2", "Exception", 1, 5, NullStart: true));
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var rows = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 500, 1, 3);
        Assert.Equal(12, rows.Count);
        var three = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 3, DatabaseFilter.All);
        Assert.Equal(new[] { "11", "12", "10" }, QueryIds(three));
        /* Pair 11: Exception 11 + NULL-start Aborted 4 = 15 failed runs, 4 Aborted, 11 Exception, Regular 111 + 40 = 151, total 166. */
        Assert.Contains(three, row => row.StartsWith("Sales|11|0xH11|151|4|11|166|", StringComparison.Ordinal));
    });

    /// <summary>The rows the two-phase read fetches are the candidate pairs' only: at a page of 3, the 27 pairs below the threshold are never read
    /// for their Regular rows, where the reference reads every failing pair's rows.</summary>
    [Fact]
    public Task TheTwoPhaseRead_FetchesFewerRowsOfTheWideTable_ThanTheReference() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>();
        for (var q = 1; q <= 30; q++)
        {
            for (var hour = 1; hour <= 10; hour++)
            {
                seeds.Add(new Seed("Sales", q, "0xH" + q, "Regular", 50, hour));
            }

            seeds.Add(new Seed("Sales", q, "0xH" + q, "Aborted", q, 11));
        }

        await SeedRowsAsync(connection, start, seeds, ct);
        foreach (var spec in QueryStoreBackgroundIndexes.All)
        {
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        }

        await ExecAsync(connection, $"ANALYZE {Wide}", ct);
        await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 4);
        var shipped = await WideRowsFetchedAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 4);
        var reference = await WideRowsFetchedAsync(connection, ReferenceSplitSql, end, ct, 4);
        Assert.True(shipped < reference, $"the two-phase read must fetch fewer wide-table rows than the reference: {shipped} against {reference}");
    });

    /// <summary>
    /// Pairs tied on failed runs at the cut, with different shares (the Regular runs differ), beside a pair with many Regular rows and few aborts
    /// and a lower pair. Every group tied at the cut is kept, so the share order decides as in the reference.
    /// </summary>
    [Fact]
    public Task TheTwoPhaseRead_KeepsEveryGroupTiedAtTheCut_AndTheShareOrderDecides() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 10), new("Sales", 1, "0xA", "Regular", 10),
            new("Sales", 2, "0xB", "Aborted", 10), new("Sales", 2, "0xB", "Regular", 1000),
            new("Sales", 3, "0xC", "Exception", 10), new("Sales", 3, "0xC", "Regular", 100),
            new("Sales", 4, "0xD", "Aborted", 5), new("Sales", 4, "0xD", "Regular", 5),
            /* Many Regular rows, few aborts: the Regular runs are in total_runs. */
            new("Sales", 5, "0xE", "Aborted", 2), new("Sales", 5, "0xE", "Regular", 100000),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        /* limit 2: the second largest failed_runs is 10, which three groups share. */
        var two = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 2, 1, 3, 500);
        Assert.Equal(new[] { "1", "3" }, QueryIds(two));
        var all = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 500, DatabaseFilter.All);
        Assert.Contains(all, row => row.StartsWith("Sales|5|0xE|100000|2|0|100002|", StringComparison.Ordinal));
        Assert.Equal(new[] { "1", "3", "2", "4", "5" }, QueryIds(all));
    });

    /// <summary>The monitor's own statement among the highest failed runs is left out before the threshold, so a lower pair takes its place.</summary>
    [Fact]
    public Task TheTwoPhaseRead_LeavesOutTheMonitorsOwnStatement_BeforeTheThreshold() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 99, "0xSELF", "Aborted", 1000), new("Sales", 99, "0xSELF", "Regular", 10),
            new("Sales", 1, "0xA", "Aborted", 50), new("Sales", 1, "0xA", "Regular", 10),
            new("Sales", 2, "0xB", "Aborted", 40), new("Sales", 2, "0xB", "Regular", 10),
            new("Sales", 3, "0xC", "Aborted", 30), new("Sales", 3, "0xC", "Regular", 10),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, string.Create(CultureInfo.InvariantCulture,
            $"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ({ServerId}, 'Sales', 99, 'select 1 /* {QueryStoreSelfStatement.Marker} */', now())"), ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var two = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 2, 1, 3, 500);
        Assert.Equal(new[] { "1", "2" }, QueryIds(two));
        var three = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 3, DatabaseFilter.All);
        Assert.Equal(new[] { "1", "2", "3" }, QueryIds(three));
    });

    /// <summary>Two query hashes under one (database, query id) rank as two groups with their own failed runs, and the pair keeps both.</summary>
    [Fact]
    public Task TheTwoPhaseRead_RanksTwoQueryHashesOfOnePairAsTwoGroups() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xH1", "Aborted", 30), new("Sales", 1, "0xH1", "Regular", 70),
            new("Sales", 1, "0xH2", "Exception", 3), new("Sales", 1, "0xH2", "Regular", 5),
            new("Sales", 2, "0xB", "Aborted", 10), new("Sales", 2, "0xB", "Regular", 10),
            new("Sales", 3, "0xC", "Aborted", 8), new("Sales", 3, "0xC", "Regular", 10),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var wide = await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 500, 1, 2, 3);
        Assert.Equal(new[] { "1", "2", "3", "1" }, QueryIds(wide));
        Assert.Contains(wide, row => row.StartsWith("Sales|1|0xH2|5|0|3|8|", StringComparison.Ordinal));
    });

    /// <summary>A group with a NULL database name or a NULL query id is read by the third arm, and the page equals the reference at every limit
    /// beside pairs with both keys.</summary>
    [Fact]
    public Task TheTwoPhaseRead_KeepsGroupsWithANullKey_AsTheReferenceDoes() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 20), new("Sales", 1, "0xA", "Regular", 10),
            new("Sales", 2, "0xB", "Aborted", 9), new("Sales", 2, "0xB", "Regular", 10),
            new("Sales", 3, "0xC", "Aborted", 3), new("Sales", 3, "0xC", "Regular", 10),
            new("Sales", null, "0xN1", "Aborted", 15), new("Sales", null, "0xN1", "Regular", 10),
            new(null, 7, "0xN2", "Exception", 6), new(null, 7, "0xN2", "Regular", 10),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 1, 2, 3, 4, 500);
        var all = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 500, DatabaseFilter.All);
        Assert.Equal(5, all.Count);
        Assert.Contains(all, row => row.StartsWith("Sales|NULL|0xN1|10|15|0|25|", StringComparison.Ordinal));
        Assert.Contains(all, row => row.StartsWith("NULL|7|0xN2|10|0|6|16|", StringComparison.Ordinal));
    });

    /// <summary>The database filter names one database: both phases read only it, and the page equals the reference.</summary>
    [Fact]
    public Task TheTwoPhaseRead_HonorsTheDatabaseFilter() => RunStoreAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var seeds = new List<Seed>
        {
            new("Sales", 1, "0xA", "Aborted", 50), new("Sales", 1, "0xA", "Regular", 10),
            new("Sales", 2, "0xB", "Aborted", 20), new("Sales", 2, "0xB", "Regular", 10),
            new("Sales", 3, "0xC", "Aborted", 5, 4, NullStart: true), new("Sales", 3, "0xC", "Regular", 10),
            new("Billing", 1, "0xX", "Aborted", 90), new("Billing", 1, "0xX", "Regular", 10),
            new("Billing", 4, "0xY", "Exception", 30), new("Billing", 4, "0xY", "Regular", 10),
        };
        await SeedRowsAsync(connection, start, seeds, ct);
        await ExecAsync(connection, $"ANALYZE {Wide}", ct);

        var sales = await AssertSameRowsAsync(connection, end, DatabaseFilter.One("Sales"), ct, 1, 2, 500);
        Assert.Equal(new[] { "1" }, QueryIds(sales));
        var all = await RunAbortsAsync(connection, DarlingQueryStoreAbortsReader.TableSplitSql, end, ct, 500, DatabaseFilter.One("Sales"));
        Assert.Equal(3, all.Count);
        Assert.All(all, row => Assert.StartsWith("Sales|", row, StringComparison.Ordinal));
        await AssertSameRowsAsync(connection, end, DatabaseFilter.All, ct, 1, 2, 3, 500);
    });

    /// <summary>The statement's rows exactly as the product binds it, stringified in the statement's own order.</summary>
    private static async Task<List<string>> RunAbortsAsync(
        NpgsqlConnection connection, string sql, DateTime end, CancellationToken ct, int limit = 500, DatabaseFilter? filter = null)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        DarlingMcpReadParameters.AddWindow(command, ServerId, end.AddHours(-24), end);
        DarlingMcpReadParameters.AddInt(command, limit);
        command.Parameters.Add((filter ?? DatabaseFilter.All).Parameter());
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            var values = new object[reader.FieldCount];
            reader.GetValues(values);
            rows.Add(string.Join("|", values.Select(v => v switch
            {
                DBNull => "NULL",
                DateTime stamp => stamp.ToString("O", CultureInfo.InvariantCulture),
                _ => Convert.ToString(v, CultureInfo.InvariantCulture),
            })));
        }

        return rows;
    }

    /// <summary>The rows the statement's scans of the wide table's leaves fetched: each scan's returned rows plus the rows its filter dropped,
    /// times its loops, from <c>EXPLAIN (ANALYZE, FORMAT JSON)</c> with sequential scans off (a store far larger than this one is read through
    /// its btrees, and the small seed would otherwise read a leaf whole).</summary>
    private static async Task<double> WideRowsFetchedAsync(NpgsqlConnection connection, string sql, DateTime end, CancellationToken ct, int limit = 500)
    {
        await ExecAsync(connection, "SET plan_cache_mode = force_custom_plan", ct);
        await ExecAsync(connection, "SET enable_seqscan = off", ct);
        await ExecAsync(connection, "PREPARE aborts_probe(integer, timestamp, timestamp, integer, text[]) AS " + sql, ct);
        try
        {
            var arguments = string.Create(CultureInfo.InvariantCulture, $"{ServerId}, '{Ts(end.AddHours(-24))}', '{Ts(end)}', {limit}, NULL");
            await using var command = new NpgsqlCommand($"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE aborts_probe({arguments})", connection) { CommandTimeout = 120 };
            var json = (string)(await command.ExecuteScalarAsync(ct))!;
            using var document = JsonDocument.Parse(json);
            double fetched = 0;
            void Walk(JsonElement node)
            {
                if (node.ValueKind == JsonValueKind.Object)
                {
                    if (node.TryGetProperty("Relation Name", out var relation)
                        && relation.GetString()!.StartsWith("query_store_interval_wide", StringComparison.Ordinal))
                    {
                        var rows = node.GetProperty("Actual Rows").GetDouble();
                        var removed = node.TryGetProperty("Rows Removed by Filter", out var filter) ? filter.GetDouble() : 0;
                        var rechecked = node.TryGetProperty("Rows Removed by Index Recheck", out var recheck) ? recheck.GetDouble() : 0;
                        fetched += (rows + removed + rechecked) * node.GetProperty("Actual Loops").GetDouble();
                    }

                    foreach (var property in node.EnumerateObject())
                    {
                        Walk(property.Value);
                    }
                }
                else if (node.ValueKind == JsonValueKind.Array)
                {
                    foreach (var item in node.EnumerateArray())
                    {
                        Walk(item);
                    }
                }
            }

            Walk(document.RootElement);
            return fetched;
        }
        finally
        {
            await ExecAsync(connection, "DEALLOCATE aborts_probe", ct);
            await ExecAsync(connection, "RESET enable_seqscan", ct);
        }
    }
}
