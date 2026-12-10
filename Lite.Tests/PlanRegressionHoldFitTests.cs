/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11174: on a host whose every hold costs about its floor of 1 s whatever it reads, the plan regression reads size their holds
/// from a fit of the holds' floor and time per row, and the store keeps the fit its last one-window cost read measured, so its next
/// cost read sizes its first hold from it. A compare's keyed read sizes its holds as it does without a fit. Each test forgets the
/// store's fit in its setup. Hold times are given to the reads through their seams, never timed.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionHoldFitTests : IDisposable
{
    private const string ServerName = "HoldFitServer";
    private const int ServerId = 111740;
    private const int HoursBack = 4;
    private const int BaselineHoursBack = 28;

    /// <summary>What every hold of the host the tests stand for costs before its rows: 1 s.</summary>
    private static readonly TimeSpan Floor = TimeSpan.FromSeconds(1);

    /// <summary>The writers' configured park tail in the product, 1 s, which a split read's remainder is set against.</summary>
    private static readonly TimeSpan ProductParkTail = TimeSpan.FromSeconds(1);

    /// <summary>The end of the comparison window: an hour ago, so every window is anchored and nothing is stored after it.</summary>
    private static readonly DateTime Anchor = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)).AddHours(-1), DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_11174_fit_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanRegressionHoldFitTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        DuckDbFactCollector.PlanRegressionHoldFit.ForgetForTests(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private string Row(string database, long query, long plan, string hash, long interval, DateTime collected, DateTime lastExec, long execs, double cpu) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
VALUES ({_nextId++}, {Ts(collected)}, {ServerId}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, 10, NULL)";

    /// <summary>Two intervals of one plan, each collected twice (the newer snapshot holds more executions), starting at <paramref name="from"/>.</summary>
    private IEnumerable<string> Plan(string database, long query, long plan, string hash, long firstInterval, DateTime from, double cpu)
    {
        for (var interval = 0; interval < 2; interval++)
        {
            var lastExec = from.AddMinutes(interval * 10);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(1), lastExec, 30, cpu);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(2), lastExec, 60, cpu);
        }
    }

    /// <summary>
    /// Eight rows of one query of <paramref name="database"/>: a cheap plan five days back, then with <paramref name="regressed"/> a
    /// plan that costs <paramref name="costly"/> from before the baseline window ends, a regression in both windows, else the cheap
    /// plan again two hours back, a query of one plan.
    /// </summary>
    private IEnumerable<string> Query(string database, long query, bool regressed, double costly)
    {
        var cheap = query * 10 + 1;
        var rows = Plan(database, query, cheap, "0xCHEAP" + cheap, 1, Anchor.AddDays(-5), 20_000).ToList();
        rows.AddRange(regressed
            ? Plan(database, query, query * 10 + 2, "0xCOSTLY" + (query * 10 + 2), 11, Anchor.AddHours(-30), costly)
            : Plan(database, query, cheap, "0xCHEAP" + cheap, 21, Anchor.AddHours(-2), 20_000));
        return rows;
    }

    /// <summary>Runs <paramref name="statements"/> against the store, synchronously: the store's lock is thread-affine.</summary>
    private void Execute(IEnumerable<string> statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    private static AnalysisContext Window(DateTime start, DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = start,
        TimeRangeEnd = end,
    };

    private static AnalysisContext Comparison() => Window(Anchor.AddHours(-HoursBack), Anchor);

    private static AnalysisContext Baseline() => Window(Anchor.AddHours(-BaselineHoursBack), Anchor.AddHours(-BaselineHoursBack + HoursBack));

    /// <summary>One cost read by a collector of its own keep, so it runs its statement, and the holds it took.</summary>
    private async Task<(List<DuckDbFactCollector.PlanRegressionCandidate> Rows, int Holds)> CostReadAsync(AnalysisContext context, ArchiveReadPlan plan)
    {
        var gaps = 0;
        var collector = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            AfterPlanRegressionDatabaseReadForTests = () => gaps++,
        };
        var (rows, _) = await collector.ReadPlanRegressionCostAsync(context, plan);
        return (rows, gaps + 1);
    }

    /// <summary>
    /// Fifteen databases of 8 to 120 rows, each with a regression, and a host whose every hold costs 1 s and 0.1 us a row. The first
    /// hold has spent its one-hold limit when its statement starts, so it reads the smallest database alone, and the remainder is set
    /// against the product's 1 s park tail, which a read priced from one hold's rate splits a hold a database against. Once two holds
    /// give a fit, a hold that is mostly floor sizes the rest against the one-hold ceiling, so the third hold reads every database
    /// left. The store keeps that fit, and the next read on it, by a collector of its own keep, takes one hold. Every hold's time is
    /// inside the one-hold ceiling, and both reads give the one statement's rows.
    /// </summary>
    [Fact]
    public async Task TheCostRead_OnAOneSecondFloor_TakesFewerHoldsThanDatabases_AndTheStoresNextReadTakesOne()
    {
        const int Databases = 15;
        var statements = new List<string>();
        for (var d = 1; d <= Databases; d++)
        {
            statements.AddRange(Query($"Db{d:00}", d * 100, regressed: true, 300_000 + d * 1_000));
            for (var q = 1; q < d; q++)
                statements.AddRange(Query($"Db{d:00}", d * 100 + q, regressed: false, 0));
        }
        Execute(statements);
        var context = Comparison();
        var token = TestContext.Current.CancellationToken;
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
        var given = new List<TimeSpan>();
        PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetRemainderCeilingForTests(ProductParkTail);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            var held = Floor + TimeSpan.FromMicroseconds(rows * 0.1);
            lock (given) given.Add(held);
            return held;
        });

        (List<DuckDbFactCollector.PlanRegressionCandidate> Rows, int Holds) first;
        (List<DuckDbFactCollector.PlanRegressionCandidate> Rows, int Holds) next;
        try
        {
            first = await CostReadAsync(context, plan);
            next = await CostReadAsync(context, plan);
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        List<DuckDbFactCollector.PlanRegressionCandidate> oneStatement;
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            oneStatement = await DuckDbFactCollector.ReadPlanRegressionCandidatesAsync(connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql);
        }

        Assert.Equal(Databases, oneStatement.Count);
        Assert.Equal(oneStatement, first.Rows);
        Assert.Equal(oneStatement, next.Rows);
        Assert.True(first.Holds < Databases, $"the first read took {first.Holds} holds for {Databases} databases");
        Assert.Equal(3, first.Holds);
        Assert.Equal(1, next.Holds);
        Assert.NotEmpty(given);
        Assert.All(given, held => Assert.True(held <= DuckDbFactCollector.PlanRegressionOneHoldCeiling, $"a hold was given {held}"));
    }

    /// <summary>
    /// A compare's keyed read sizes its holds as it does with no fit, on a store that holds a fit of a host whose every hold costs 1 s
    /// (#11174): seven databases of eight rows, a row price of <see cref="DuckDbFactCollector.PlanRegressionStatementRowMicroseconds"/>,
    /// and a target that prices two databases and four rows more, which the keyed sizing turns into five holds (#9994, #10689). A fit
    /// applied to the compare would size its first hold at the one-hold ceiling and read the seven databases in one or two holds. The
    /// compare takes the five holds and leaves the store's fit as the cost read measured it.
    /// </summary>
    [Fact]
    public async Task TheCompare_OnAStoreHoldingAFit_TakesTheHoldsItsKeyedSizingGives_AndLeavesTheFitAsItWas()
    {
        const int Databases = 7;
        const int DatabasesAHold = 2;
        var statements = new List<string>();
        for (var q = 1; q <= Databases; q++)
            statements.AddRange(Query("Db" + q, q, regressed: true, 300_000));
        Execute(statements);
        var taught = new DuckDbFactCollector.PlanRegressionHoldFit(Floor.TotalMicroseconds, 0.1);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, taught);
        var target = TimeSpan.FromMicroseconds(DuckDbFactCollector.PlanRegressionStatementRowMicroseconds * (8 * DatabasesAHold + 4));
        var holds = 0;
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            PlanRegressionHoldTargetForTests = target,
            InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref holds),
        };
        DuckDbFactCollector.SetRowPriceForTests(_ => DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(target * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromMilliseconds(1));

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        /* The first hold reads the smallest database alone, the second the next one alone, and the five left go two a hold. */
        Assert.Equal(2 + (Databases - 2 + DatabasesAHold - 1) / DatabasesAHold, holds);
        Assert.Equal(5, holds);
        Assert.Equal(1.0, price.Factor);
        Assert.Equal<DuckDbFactCollector.PlanRegressionHoldFit?>(taught, DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb));
    }
}
