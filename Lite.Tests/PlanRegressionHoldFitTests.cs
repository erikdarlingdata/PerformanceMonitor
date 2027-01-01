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
/// from a fit of the holds' floor and time per row, and the store keeps, for each server, the fit that server's last one-window cost
/// read measured, so that server's next cost read sizes its first hold from it (#11345). A fit sizes only the read that measured it
/// on the server it measured: a compare's keyed read, and another server's cost read, size their holds as they do without a fit.
/// Each test forgets the server's fit in its setup. Hold times are given to the reads through their seams, never timed.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionHoldFitTests : IDisposable
{
    private const string ServerName = "HoldFitServer";
    private const int ServerId = 111740;

    /// <summary>A second server of the same store.</summary>
    private const int OtherServerId = ServerId + 1;

    private const DuckDbFactCollector.PlanRegressionFitRead CostRead = DuckDbFactCollector.PlanRegressionFitRead.OneWindowCost;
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

    /// <summary>The server the rows being seeded belong to.</summary>
    private int _seedServerId = ServerId;

    public PlanRegressionHoldFitTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        DuckDbFactCollector.PlanRegressionHoldFit.Forget(_duckDb, ServerId, CostRead);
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
VALUES ({_nextId++}, {Ts(collected)}, {_seedServerId}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, 10, NULL)";

    /// <summary>Two intervals of one plan, each collected twice (the newer snapshot holds more executions), starting at <paramref name="from"/>, <paramref name="minutesApart"/> minutes apart.</summary>
    private IEnumerable<string> Plan(string database, long query, long plan, string hash, long firstInterval, DateTime from, double cpu, int minutesApart = 10)
    {
        for (var interval = 0; interval < 2; interval++)
        {
            var lastExec = from.AddMinutes(interval * minutesApart);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(1), lastExec, 30, cpu);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(2), lastExec, 60, cpu);
        }
    }

    /// <summary>
    /// Eight rows of one query of <paramref name="database"/>: a cheap plan five days back, then with <paramref name="regressed"/> a
    /// plan that costs <paramref name="costly"/> in an interval of each window, a regression in both windows, else the cheap
    /// plan again two hours back, a query of one plan.
    /// </summary>
    private IEnumerable<string> Query(string database, long query, bool regressed, double costly)
    {
        var cheap = query * 10 + 1;
        var rows = Plan(database, query, cheap, "0xCHEAP" + cheap, 1, Anchor.AddDays(-5), 20_000).ToList();
        rows.AddRange(regressed
            ? Plan(database, query, query * 10 + 2, "0xCOSTLY" + (query * 10 + 2), 11, Anchor.AddHours(-27), costly, minutesApart: 25 * 60)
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

    private static AnalysisContext Window(DateTime start, DateTime end, int serverId = ServerId) => new()
    {
        ServerId = serverId,
        ServerName = ServerName,
        TimeRangeStart = start,
        TimeRangeEnd = end,
    };

    private static AnalysisContext Comparison(int serverId = ServerId) => Window(Anchor.AddHours(-HoursBack), Anchor, serverId);

    private static AnalysisContext Baseline(int serverId = ServerId) => Window(Anchor.AddHours(-BaselineHoursBack), Anchor.AddHours(-BaselineHoursBack + HoursBack), serverId);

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
    /// A compare's keyed read sizes its holds as it does with no fit of its own, whatever fit the store holds for another read or
    /// another server (#11345): seven databases of eight rows, a row price of
    /// <see cref="DuckDbFactCollector.PlanRegressionStatementRowMicroseconds"/>, and a target whose room prices two databases at the keyed sizer's
    /// fit, which the keyed sizing turns into five holds (#9994, #10689). A fit applied to the compare would size its first hold at
    /// the one-hold ceiling and read the seven databases in one or two holds. The fit is one this server's own one-window cost read
    /// measured, or one another server's cost read or compare measured. The compare takes the five holds and leaves that fit as it
    /// was measured.
    /// </summary>
    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(1, true)]
    public async Task TheCompare_OnAServerWithNoFitOfItsOwn_TakesTheHoldsItsKeyedSizingGives_AndLeavesTheOtherFitAsItWas(
        int serverOffset, bool taughtByACompare)
    {
        var taughtRead = taughtByACompare ? DuckDbFactCollector.PlanRegressionFitRead.Compare : CostRead;
        const int Databases = 7;
        const int DatabasesAHold = 2;
        var statements = new List<string>();
        for (var q = 1; q <= Databases; q++)
            statements.AddRange(Query("Db" + q, q, regressed: true, 300_000));
        Execute(statements);
        var taught = new DuckDbFactCollector.PlanRegressionHoldFit(Floor.TotalMicroseconds, 0.1);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId + serverOffset, taughtRead, taught);
        /* The sizer prices a database of eight rows and one query at the prior of a row and a key, and holds a database whose first
           piece is read to two thirds of the room, so a room of 1.5 times 2.5 prices fits two of them. */
        var databasePrice = PlanRegressionKeyedHoldSizer.PriorMicrosPerDatabaseRow * 8 + PlanRegressionKeyedHoldSizer.PriorMicrosPerKey;
        var target = TimeSpan.FromMicroseconds(databasePrice * 1.5 * (DatabasesAHold + 0.5));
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
        Assert.Equal<DuckDbFactCollector.PlanRegressionHoldFit?>(
            taught, DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId + serverOffset, taughtRead));
        /* The compare learns its own fit under its own key and leaves the cost read's fit of this server alone. */
        Assert.NotNull(DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, DuckDbFactCollector.PlanRegressionFitRead.Compare));
        Assert.Equal(serverOffset == 0, DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead) is not null);
    }

    private const int FifteenDatabases = 15;

    /// <summary>The rows the fifteen databases of <see cref="SeedFifteenDatabasesAsync"/> hold between them: 8, 16, ... 120.</summary>
    private const long FifteenDatabasesRows = 8 * FifteenDatabases * (FifteenDatabases + 1) / 2;

    /// <summary>Fifteen databases of 8 to 120 rows, each with one regression, the read's window and plan, and the one statement's answer.</summary>
    private async Task<(AnalysisContext Context, ArchiveReadPlan Plan, List<DuckDbFactCollector.PlanRegressionCandidate> OneStatement)> SeedFifteenDatabasesAsync(
        int serverId = ServerId)
    {
        _seedServerId = serverId;
        var statements = new List<string>();
        for (var d = 1; d <= FifteenDatabases; d++)
        {
            statements.AddRange(Query($"Db{d:00}", d * 100, regressed: true, 300_000 + d * 1_000));
            for (var q = 1; q < d; q++)
                statements.AddRange(Query($"Db{d:00}", d * 100 + q, regressed: false, 0));
        }
        Execute(statements);
        _seedServerId = ServerId;
        var context = Comparison(serverId);
        var token = TestContext.Current.CancellationToken;
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
        List<DuckDbFactCollector.PlanRegressionCandidate> oneStatement;
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            oneStatement = await DuckDbFactCollector.ReadPlanRegressionCandidatesAsync(connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql);
        }

        Assert.Equal(FifteenDatabases, oneStatement.Count);
        return (context, plan, oneStatement);
    }

    /// <summary>
    /// One cost read with each hold's time given by <paramref name="holdTime"/> from the rows it read, the first hold counted as having
    /// spent <paramref name="firstSpent"/> before its statement and its list as having taken <paramref name="listTime"/>, and each hold
    /// the read was given, in the order they were asked for.
    /// </summary>
    private async Task<(List<DuckDbFactCollector.PlanRegressionCandidate> Rows, int Holds, List<(long Rows, TimeSpan Held)> Given)> CostReadWithHoldTimesAsync(
        AnalysisContext context, ArchiveReadPlan plan, TimeSpan firstSpent, Func<long, TimeSpan> holdTime, TimeSpan? listTime = null)
    {
        var given = new List<(long Rows, TimeSpan Held)>();
        PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        DuckDbFactCollector.SetFirstHoldSpentForTests(firstSpent);
        DuckDbFactCollector.SetRemainderCeilingForTests(ProductParkTail);
        DuckDbFactCollector.SetListTimeForTests(listTime);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            var held = holdTime(rows);
            lock (given) given.Add((rows, held));
            return held;
        });
        try
        {
            var read = await CostReadAsync(context, plan);
            return (read.Rows, read.Holds, given);
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetListTimeForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }
    }

    /// <summary>
    /// A store whose fit says a hold costs 1 s and 0.1 us a row, on a host that has since slowed so that every hold takes 3 s (#11174).
    /// The stored fit puts the whole read in one hold, a read that learns nothing, and that hold runs past the estimate the fit gave it,
    /// so the store forgets the fit. The next read sizes as a store with no fit does, splits, and learns a floor near the 3 s the host
    /// now takes. Both reads give the one statement's rows.
    /// </summary>
    [Fact]
    public async Task AStaleFit_IsForgottenByTheOneHoldReadItSized_AndTheNextReadLearnsTheSlowerHost()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, new DuckDbFactCollector.PlanRegressionHoldFit(Floor.TotalMicroseconds, 0.1));
        var slow = TimeSpan.FromSeconds(3);
        var firstSpent = DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;

        var stale = await CostReadWithHoldTimesAsync(context, plan, firstSpent, _ => slow);
        var afterStale = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead);
        var next = await CostReadWithHoldTimesAsync(context, plan, firstSpent, _ => slow);
        var learned = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead);

        Assert.Equal(1, stale.Holds);
        Assert.Equal(oneStatement, stale.Rows);
        Assert.Null(afterStale);
        Assert.True(next.Holds >= 2, $"the read after the stale one took {next.Holds} holds");
        Assert.Equal(oneStatement, next.Rows);
        Assert.NotNull(learned);
        Assert.InRange(learned!.Value.FixedMicros, TimeSpan.FromSeconds(2.5).TotalMicroseconds, slow.TotalMicroseconds);
    }

    /// <summary>
    /// A one-hold read whose hold runs inside the estimate its fit gave it leaves the fit as it is (#11174): the store does not forget
    /// a fit the host still bears out. It passes on the code before the forget rule existed and fails if the rule forgets the fit of
    /// every read that learns nothing, so it pins the rule's overrun condition.
    /// </summary>
    [Fact]
    public async Task AOneHoldRead_InsideItsEstimate_LeavesTheStoresFitAsItWas()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        var taught = new DuckDbFactCollector.PlanRegressionHoldFit(Floor.TotalMicroseconds, 0.1);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, taught);
        var firstSpent = DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;

        var read = await CostReadWithHoldTimesAsync(context, plan, firstSpent, rows => Floor + TimeSpan.FromMicroseconds(rows * 0.1));

        Assert.Equal(1, read.Holds);
        Assert.Equal(oneStatement, read.Rows);
        Assert.Equal<DuckDbFactCollector.PlanRegressionHoldFit?>(taught, DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead));
    }

    /// <summary>
    /// A fit that puts the whole read past the one-hold ceiling, with a floor small against its rate (#11174): the fit says a hold of
    /// the target's length is not mostly floor, so the first hold, which leaves databases behind, is sized to the target at the fitted
    /// rate, 0.9 s of rows at 5 ms a row, 180 rows, and takes the databases of 120 and 56 rows that fit them. Sized to the ceiling it
    /// would take 520. Both the first hold and the whole read answer as the one statement does.
    /// </summary>
    [Fact]
    public async Task TheFirstHold_PastTheCeiling_OnAFitThatIsNotMostlyFloor_IsSizedToTheTarget()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        const double MicrosPerRow = 5_000;
        var floor = TimeSpan.FromMilliseconds(100);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, new DuckDbFactCollector.PlanRegressionHoldFit(floor.TotalMicroseconds, MicrosPerRow));

        var read = await CostReadWithHoldTimesAsync(context, plan, TimeSpan.Zero, rows => floor + TimeSpan.FromMicroseconds(rows * MicrosPerRow));

        Assert.True(floor.TotalMicroseconds + FifteenDatabasesRows * MicrosPerRow * DuckDbFactCollector.PlanRegressionRemainderRateMargin
            > DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds, "the whole read is inside the ceiling");
        Assert.Equal(120 + 56, read.Given[0].Rows);
        Assert.Equal(oneStatement, read.Rows);
    }

    /// <summary>
    /// The same read on a fit that is mostly floor, 0.95 s of the 1 s target (#11174): a hold of that length costs little past its
    /// floor, so the first hold is sized to the ceiling at the fitted rate times the margin, 3.05 s of rows at 7.5 ms a row, 406 rows,
    /// and takes the databases of 120, 112, 104 and 64 rows that fit them. Sized to the target it would take the 8 rows of the smallest.
    /// </summary>
    [Fact]
    public async Task TheFirstHold_PastTheCeiling_OnAFitThatIsMostlyFloor_IsSizedToTheCeiling()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        const double MicrosPerRow = 5_000;
        var floor = TimeSpan.FromMilliseconds(950);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, new DuckDbFactCollector.PlanRegressionHoldFit(floor.TotalMicroseconds, MicrosPerRow));

        var read = await CostReadWithHoldTimesAsync(context, plan, TimeSpan.Zero, rows => floor + TimeSpan.FromMicroseconds(rows * MicrosPerRow));

        Assert.Equal(120 + 112 + 104 + 64, read.Given[0].Rows);
        Assert.Equal(oneStatement, read.Rows);
    }

    /// <summary>
    /// A host whose rows cost the fitted rate times the margin, 7.5 ms a row against a fit of 5 ms (#11174): the first hold's rows
    /// come from the ceiling less the floor over the rate times the margin, 406 rows, so the first hold takes the 400 rows of its
    /// databases and 3.95 s of the 4 s ceiling, and every hold of the read stays inside it. Sized without the margin the first hold
    /// would take 608 rows and 5.5 s. The whole read at that rate would take 8.15 s, so the ceiling is what splits it.
    /// </summary>
    [Fact]
    public async Task TheCeiling_BindsTheFirstHold_AtTheFittedRateTimesTheMargin_AndEveryHoldStaysInsideIt()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        const double FittedMicrosPerRow = 5_000;
        const double RealMicrosPerRow = FittedMicrosPerRow * DuckDbFactCollector.PlanRegressionRemainderRateMargin;
        var floor = TimeSpan.FromMilliseconds(950);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, new DuckDbFactCollector.PlanRegressionHoldFit(floor.TotalMicroseconds, FittedMicrosPerRow));

        var read = await CostReadWithHoldTimesAsync(context, plan, TimeSpan.Zero, rows => floor + TimeSpan.FromMicroseconds(rows * RealMicrosPerRow));

        Assert.True(floor + TimeSpan.FromMicroseconds(FifteenDatabasesRows * RealMicrosPerRow) > DuckDbFactCollector.PlanRegressionOneHoldCeiling,
            "the whole read is inside the ceiling, so it does not bind");
        Assert.True(read.Holds > 1, "the read took one hold");
        Assert.Equal(120 + 112 + 104 + 64, read.Given[0].Rows);
        Assert.True(read.Given[0].Held > DuckDbFactCollector.PlanRegressionOneHoldCeiling - TimeSpan.FromMilliseconds(100), $"the first hold was given {read.Given[0].Held}");
        Assert.All(read.Given, given => Assert.True(given.Held <= DuckDbFactCollector.PlanRegressionOneHoldCeiling, $"a hold of {given.Rows} rows was given {given.Held}"));
        Assert.Equal(oneStatement, read.Rows);
    }

    /// <summary>
    /// The first hold of a cost read lists the databases and a later hold lists none, so the list's time is no part of the fit's first
    /// point (#11174). The same holds with a first hold two seconds longer, the two seconds the list took, fit as the holds with no
    /// list do: the same floor and the same time per row.
    /// </summary>
    [Fact]
    public async Task TheFirstHoldsListTime_IsLeftOutOfTheFit()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        var list = TimeSpan.FromSeconds(2);
        var firstSpent = DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;
        const long smallest = 8;
        TimeSpan Hold(long rows) => TimeSpan.FromMilliseconds(200) + TimeSpan.FromMicroseconds(rows * 1_000);

        var withList = await CostReadWithHoldTimesAsync(context, plan, firstSpent, rows => rows == smallest ? Hold(rows) + list : Hold(rows), list);
        var fitWithList = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead);
        DuckDbFactCollector.PlanRegressionHoldFit.Forget(_duckDb, ServerId, CostRead);
        var withoutList = await CostReadWithHoldTimesAsync(context, plan, firstSpent, Hold);
        var fitWithoutList = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead);

        Assert.True(withList.Holds >= 3, $"the read took {withList.Holds} holds");
        Assert.Equal(withoutList.Holds, withList.Holds);
        Assert.Equal(oneStatement, withList.Rows);
        Assert.Equal(oneStatement, withoutList.Rows);
        Assert.NotNull(fitWithoutList);
        Assert.Equal(fitWithoutList, fitWithList);
    }

    /// <summary>
    /// A store holding a fit, whose cost reads each run their first hold past the overrun mark (#11314): the fit sized that hold, which
    /// is planned longer than the price would plan it, so it teaches the price nothing. Two overruns in a row from the price's own
    /// first holds raise the factor the compare's keyed read shares, and these two leave it at 1. The fit is taught again before the
    /// second read because the first read, which learns nothing and overran its estimate, makes the store forget it.
    /// </summary>
    [Fact]
    public async Task AFirstHoldTheFitSized_RunningPastTheOverrunMarkTwice_LeavesThePricesFactorAtOne()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        var taught = new DuckDbFactCollector.PlanRegressionHoldFit(Floor.TotalMicroseconds, 0.1);
        var slow = TimeSpan.FromSeconds(3);
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetRemainderCeilingForTests(ProductParkTail);
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => slow);
        (List<DuckDbFactCollector.PlanRegressionCandidate> Rows, int Holds) first, second;
        try
        {
            DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, taught);
            first = await CostReadAsync(context, plan);
            DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, taught);
            second = await CostReadAsync(context, plan);
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        Assert.Equal(1, first.Holds);
        Assert.Equal(1, second.Holds);
        Assert.Equal(oneStatement, second.Rows);
        Assert.Equal(1.0, price.Factor);
    }

    /// <summary>
    /// A read's second hold has one hold behind it, too few to fit, so it is sized from the fit the store holds (#11314). The stored fit
    /// says a hold costs 100 ms and 5 ms a row, so the first hold takes 176 rows and the second, sized to the target at that rate, 180
    /// rows, takes the 112 rows of the largest database left. The host is faster than the fit, 2.5 ms a row. Sized from that one
    /// hold's measured rate instead, the second hold would take three or more databases.
    /// </summary>
    [Fact]
    public async Task TheSecondHold_OnAStoreHoldingAFit_IsSizedFromTheStoredFit()
    {
        var (context, plan, oneStatement) = await SeedFifteenDatabasesAsync();
        const double StoredMicrosPerRow = 5_000;
        const double RealMicrosPerRow = 2_500;
        var floor = TimeSpan.FromMilliseconds(100);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, CostRead, new DuckDbFactCollector.PlanRegressionHoldFit(floor.TotalMicroseconds, StoredMicrosPerRow));

        var read = await CostReadWithHoldTimesAsync(context, plan, TimeSpan.Zero, rows => floor + TimeSpan.FromMicroseconds(rows * RealMicrosPerRow));

        Assert.Equal(120 + 56, read.Given[0].Rows);
        /* The seam is asked for the first hold more than once, so the second hold is the first row count that is not the first's. */
        Assert.Equal(112, read.Given.First(given => given.Rows != 120 + 56).Rows);
        Assert.Equal(oneStatement, read.Rows);
    }

    /// <summary>
    /// A fit one server's one-window cost read learned sizes that server's next cost read and no other server's (#11345). Two servers
    /// hold the same fifteen databases on a host whose every hold costs 1 s and 0.1 us a row. Server A's first read takes three holds
    /// and learns the fit. Server B has none, so its first read, given the same hold times, also takes three holds, where a fit
    /// applied to it would have read it in one. Server A's next read takes one hold from its own fit, and B's fit is still its own.
    /// </summary>
    [Fact]
    public async Task AFitOneServersCostReadLearned_SizesThatServersNextCostRead_AndNotAnotherServers()
    {
        var (contextA, plan, oneStatementA) = await SeedFifteenDatabasesAsync();
        var (contextB, _, oneStatementB) = await SeedFifteenDatabasesAsync(OtherServerId);
        var firstSpent = DuckDbFactCollector.PlanRegressionHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;
        TimeSpan Hold(long rows) => Floor + TimeSpan.FromMicroseconds(rows * 0.1);

        var firstOnA = await CostReadWithHoldTimesAsync(contextA, plan, firstSpent, Hold);
        var fitOfA = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, CostRead);
        var fitOfBBefore = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, OtherServerId, CostRead);
        var firstOnB = await CostReadWithHoldTimesAsync(contextB, plan, firstSpent, Hold);
        var fitOfB = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, OtherServerId, CostRead);
        var nextOnA = await CostReadWithHoldTimesAsync(contextA, plan, firstSpent, Hold);

        Assert.Equal(oneStatementA, firstOnA.Rows);
        Assert.Equal(oneStatementB, firstOnB.Rows);
        Assert.Equal(oneStatementA, nextOnA.Rows);
        Assert.NotNull(fitOfA);
        Assert.Null(fitOfBBefore);
        Assert.Equal(3, firstOnA.Holds);
        Assert.Equal(3, firstOnB.Holds);
        Assert.NotNull(fitOfB);
        Assert.Equal(1, nextOnA.Holds);
        /* The two compares of one server's reads are two fits: the cost read learned none for the compare. */
        Assert.Null(DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, DuckDbFactCollector.PlanRegressionFitRead.Compare));
    }

    /// <summary>
    /// The fit's edge cases (#11314), each a pair of holds as (rows, seconds). Equal rows, or one hold, fit nothing. A slope that comes
    /// out negative is raised to a tenth of the cheapest hold's time per row. A floor below zero is raised to zero, and one above the
    /// shortest hold is lowered to it.
    /// </summary>
    [Theory]
    [InlineData(100, 1.0, 100, 2.0, null, null)]
    [InlineData(100, 1.0, 200, 0.9, 882_500.0, 450.0)]
    [InlineData(1000, 1.0, 2000, 0.5, 500_000.0, 25.0)]
    [InlineData(100, 1.0, 200, 3.0, 0.0, 20_000.0)]
    public void TheFit_ClampsItsSlopeAndFloor_AndNeedsTwoDifferentRowCounts(long rowsA, double secondsA, long rowsB, double secondsB, double? fixedMicros, double? microsPerRow)
    {
        var holds = new List<(long Rows, TimeSpan Held)> { (rowsA, TimeSpan.FromSeconds(secondsA)), (rowsB, TimeSpan.FromSeconds(secondsB)) };

        var fit = DuckDbFactCollector.PlanRegressionHoldFit.From(holds);

        if (fixedMicros is null)
        {
            Assert.Null(fit);
            Assert.Null(DuckDbFactCollector.PlanRegressionHoldFit.From(holds.Take(1).ToList()));
            return;
        }

        Assert.NotNull(fit);
        Assert.Equal(fixedMicros.Value, fit!.Value.FixedMicros, 3);
        Assert.Equal(microsPerRow!.Value, fit.Value.MicrosPerRow, 3);
    }
}
