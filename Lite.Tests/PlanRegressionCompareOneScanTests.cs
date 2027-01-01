/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: a compare reads the plan regression cost rows of its two windows in one scan. The statement is counted through the collector's
/// and the keep's counters, never timed, and each window's rows, facts and reply are held against the same compare with a statement per window.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionCompareOneScanTests : IDisposable
{
    private const string ServerName = "TestServer";
    private const int HoursBack = 4;
    private const int BaselineHoursBack = 28;

    /// <summary>The end of the comparison window: an hour ago, so every window is anchored and nothing is stored after it.</summary>
    private static readonly DateTime Anchor = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)).AddHours(-1), DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_9994_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 1;

    public PlanRegressionCompareOneScanTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);

        /* Windows auth, so AddServer never touches the credential store. The id is the one the MCP tool resolves the name to. */
        _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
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
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount)
VALUES ({_nextId++}, {Ts(collected)}, {_serverId}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, 10)";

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

    /// <summary>What a seeded query's newest plan does in each window.</summary>
    public enum Regresses
    {
        /// <summary>The costly plan is the newest in both windows and runs in each.</summary>
        InBoth,

        /// <summary>The costly plan starts after the baseline window ends.</summary>
        InComparisonOnly,

        /// <summary>The costly plan is the newest as the baseline window ends, and the cheap plan runs again before the comparison window ends.</summary>
        InBaselineOnly,

        /// <summary>A second plan that costs what the first does.</summary>
        InNeither,

        /// <summary>The four kinds above in turn.</summary>
        Mixed,

        /// <summary>The costly plan is the newest in both windows and last ran in the baseline window, before the comparison window.</summary>
        StoppedBeforeComparison,
    }

    /// <summary>Seeds <paramref name="queries"/> queries over three databases, each with a cheap plan five days back and a second plan placed by <paramref name="kind"/>.</summary>
    private void Seed(Regresses kind, int queries, int databases = 3)
    {
        var statements = new List<string>();
        for (var q = 1; q <= queries; q++)
        {
            var database = "Db" + (q % databases + 1);
            var cheap = q * 10 + 1;
            var second = q * 10 + 2;
            var costly = 200_000 + q * 1_000;
            var own = kind == Regresses.Mixed ? (Regresses)(q % 4) : kind;
            statements.AddRange(Plan(database, q, cheap, "0xCHEAP" + cheap, 1, Anchor.AddDays(-5), 20_000));
            switch (own)
            {
                case Regresses.InBoth:
                    statements.AddRange(Plan(database, q, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-27), costly));
                    statements.AddRange(Plan(database, q, second, "0xCOSTLY" + second, 21, Anchor.AddHours(-2), costly));
                    break;
                case Regresses.StoppedBeforeComparison:
                    statements.AddRange(Plan(database, q, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-27), costly));
                    break;
                case Regresses.InComparisonOnly:
                    statements.AddRange(Plan(database, q, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-2), costly));
                    break;
                case Regresses.InBaselineOnly:
                    statements.AddRange(Plan(database, q, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-27), costly));
                    statements.AddRange(Plan(database, q, cheap, "0xCHEAP" + cheap, 21, Anchor.AddHours(-2), 20_000));
                    break;
                default:
                    statements.AddRange(Plan(database, q, second, "0xSAME" + second, 11, Anchor.AddHours(-27), 20_000));
                    break;
            }
        }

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

    private static DateTime ComparisonStart => Anchor.AddHours(-HoursBack);
    private static DateTime BaselineStart => Anchor.AddHours(-BaselineHoursBack);
    private static DateTime BaselineEnd => Anchor.AddHours(-BaselineHoursBack + HoursBack);

    private AnalysisContext Window(DateTime start, DateTime end, bool clock = false) => new()
    {
        ServerId = _serverId,
        ServerName = ServerName,
        TimeRangeStart = start,
        TimeRangeEnd = end,
        WindowEndsAtClock = clock,
    };

    private AnalysisContext Baseline(bool clock = false) => Window(BaselineStart, BaselineEnd, clock);

    private AnalysisContext Comparison(bool clock = false) => Window(ComparisonStart, Anchor, clock);

    /// <summary>The two windows' facts of one compare, read as <c>compare_analysis</c> reads them.</summary>
    private async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts)> CompareAsync(AnalysisService service)
    {
        var compared = await service.ComparePeriodsAsync(
            _serverId, ServerName, BaselineStart, BaselineEnd, ComparisonStart, Anchor,
            TestContext.Current.CancellationToken, interactive: true);
        return (compared.BaselineFacts, compared.ComparisonFacts);
    }

    /// <summary>Every figure of every fact, so two fact lists that print alike are the same facts.</summary>
    private static List<string> Describe(IEnumerable<Fact> facts) => facts
        .Select(f => string.Create(CultureInfo.InvariantCulture,
            $"{f.Source}/{f.Key} = {f.Value:R}, severity {f.Severity:R}, object {f.ObjectName}, [{string.Join(", ", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => string.Create(CultureInfo.InvariantCulture, $"{m.Key}={m.Value:R}")))}]"))
        .OrderBy(s => s, StringComparer.Ordinal)
        .ToList();

    private static int? Offenders(IEnumerable<Fact> facts) =>
        (int?)facts.FirstOrDefault(f => f.Key == "PLAN_REGRESSION")?.Metadata["offender_count"];

    [Fact]
    public async Task AFirstCompare_RunsTheCostStatementOnce_AndARepeatRunsNone()
    {
        Seed(Regresses.InBoth, queries: 6);
        var keep = PlanRegressionCostKeep.For(_duckDb);

        var first = new AnalysisService(_duckDb);
        var (baselineFacts, comparisonFacts) = await CompareAsync(first);

        Assert.Equal(1, first.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(1, keep.StatementRuns);
        /* Each window's fact pass took its rows from the keep. */
        Assert.Equal(2, keep.Hits);
        Assert.Equal(6, Offenders(baselineFacts));
        Assert.Equal(6, Offenders(comparisonFacts));

        /* A second service, as a second MCP call builds one. */
        var repeat = new AnalysisService(_duckDb);
        await CompareAsync(repeat);
        Assert.Equal(0, repeat.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(1, keep.StatementRuns);
    }

    [Fact]
    public async Task ACompareWithAStatementPerWindow_RunsTwo_SoTheCountSeesTheDifference()
    {
        Seed(Regresses.InBoth, queries: 6);
        var keep = PlanRegressionCostKeep.For(_duckDb);

        var separate = new AnalysisService(_duckDb) { PairsCompareCostReads = false };
        await CompareAsync(separate);

        Assert.Equal(2, separate.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(2, keep.StatementRuns);
    }

    [Fact]
    public async Task AFirstCompareTool_RunsTheCostStatementOnce()
    {
        Seed(Regresses.Mixed, queries: 8);
        var keep = PlanRegressionCostKeep.For(_duckDb);
        var service = new AnalysisService(_duckDb);

        var reply = await McpAnalysisTools.CompareAnalysis(
            service, _serverManager, null, HoursBack, BaselineHoursBack, DateTime.SpecifyKind(Anchor, DateTimeKind.Utc).ToString("o"), TestContext.Current.CancellationToken);

        Assert.Contains("PLAN_REGRESSION", reply, StringComparison.Ordinal);
        Assert.Equal(1, service.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(1, keep.StatementRuns);
    }

    [Theory]
    [InlineData(Regresses.InBoth, 6, 6)]
    [InlineData(Regresses.InComparisonOnly, null, 6)]
    [InlineData(Regresses.InBaselineOnly, 6, null)]
    [InlineData(Regresses.InNeither, null, null)]
    [InlineData(Regresses.Mixed, 4, 4)]
    [InlineData(Regresses.StoppedBeforeComparison, 6, null)]
    public async Task TheFactsAndTheReplyOfBothWindows_AreThoseOfACompareWithAStatementPerWindow(Regresses kind, int? baselineOffenders, int? comparisonOffenders)
    {
        Seed(kind, queries: kind == Regresses.Mixed ? 8 : 6);
        var keep = PlanRegressionCostKeep.For(_duckDb);
        var asOf = DateTime.SpecifyKind(Anchor, DateTimeKind.Utc).ToString("o");
        var token = TestContext.Current.CancellationToken;

        var oneScan = await CompareAsync(new AnalysisService(_duckDb));
        keep.Clear();
        var oneScanReply = await McpAnalysisTools.CompareAnalysis(new AnalysisService(_duckDb), _serverManager, null, HoursBack, BaselineHoursBack, asOf, token);
        Assert.Equal(2, keep.StatementRuns);

        /* The reference: nothing kept, and each window runs its own statement. */
        keep.Clear();
        var perWindow = await CompareAsync(new AnalysisService(_duckDb) { PairsCompareCostReads = false });
        keep.Clear();
        var perWindowReply = await McpAnalysisTools.CompareAnalysis(
            new AnalysisService(_duckDb) { PairsCompareCostReads = false }, _serverManager, null, HoursBack, BaselineHoursBack, asOf, token);
        Assert.Equal(6, keep.StatementRuns);

        Assert.Equal(Describe(perWindow.BaselineFacts), Describe(oneScan.BaselineFacts));
        Assert.Equal(Describe(perWindow.ComparisonFacts), Describe(oneScan.ComparisonFacts));
        Assert.Equal(perWindowReply, oneScanReply);

        /* The seed puts the regressions where the case says, so the equalities above compare the windows the case names. */
        Assert.Equal(baselineOffenders, Offenders(oneScan.BaselineFacts));
        Assert.Equal(comparisonOffenders, Offenders(oneScan.ComparisonFacts));
    }

    [Theory]
    [InlineData(Regresses.InBoth, false)]
    [InlineData(Regresses.InComparisonOnly, false)]
    [InlineData(Regresses.InBaselineOnly, false)]
    [InlineData(Regresses.InNeither, false)]
    [InlineData(Regresses.Mixed, false)]
    [InlineData(Regresses.Mixed, true)]
    [InlineData(Regresses.StoppedBeforeComparison, false)]
    public async Task EachWindowsRows_AreTheRowsItsOwnStatementReturns_WithTheDatabasesReadTogetherOrInTurn(Regresses kind, bool clock)
    {
        Seed(kind, queries: 12);
        var token = TestContext.Current.CancellationToken;

        foreach (var holdTarget in new TimeSpan?[] { null, TimeSpan.Zero })
        {
            var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHoldTargetForTests = holdTarget };
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(clock), Comparison(clock)));

            foreach (var context in new[] { Baseline(clock), Comparison(clock) })
            {
                var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
                var (fromOneScan, oneScanTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
                var (own, ownTime) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);

                Assert.True(oneScanTime.FromKeep);
                Assert.False(ownTime.FromKeep);
                Assert.Equal(own, fromOneScan);
                Assert.Equal(ownTime.LeftOut, oneScanTime.LeftOut);
            }

            Assert.Equal(1, paired.PlanRegressionCostStatementRunsForTests);
        }
    }

    [Fact]
    public async Task ABudgetedWriterThatArrivesAtTheStartOfThePairRead_GetsTheLockBetweenItsDatabaseBatches()
    {
        /* Three databases and a hold target of zero, so the pair read is a batch per database: the largest under the hold that listed
           them, then the others in turn. The writer arrives inside the first batch's hold with the 5 s budget of the housekeeping
           writers and parks at once (a park tail as long as its budget), so it gets the lock where that hold ends and the next batch
           waits for it. A read over every database in one hold lets it in only after the read's last statement, however long that takes. */
        Seed(Regresses.InBoth, queries: 20, databases: 3);
        /* #10330: a hold's fixed cost and the park tail a remainder is set against count as none, so the read splits into the batches
           its target sizes. */
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        var budget = TimeSpan.FromSeconds(5);
        _duckDb.WriteLockParkTail = budget;
        var holds = 0;
        var holdsWhenTheWriterGotIn = -1;
        Task? writer = null;
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            PlanRegressionHoldTargetForTests = TimeSpan.Zero,
            InPlanRegressionComparePairHoldForTests = () =>
            {
                if (Interlocked.Increment(ref holds) != 1) return;
                writer = Task.Run(() =>
                {
                    using var held = _duckDb.AcquireWriteLock(budget);
                    holdsWhenTheWriterGotIn = Volatile.Read(ref holds);
                });
                /* Parked and queued on the lock: the parked count rises before the writer asks for the lock, and a hold that ends in between
                   lets the next batch in first. Up to 30 s, a hang guard only. */
                TestWait.WaitUntil(
                    () => _duckDb.ParkedWriterCountForTests > 0 && DuckDbInitializer.WaitingWriteCountForTests > 0,
                    TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(5), "the writer parked behind the pair read");
            },
        };

        Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        Assert.NotNull(writer);
        /* Throws when the writer's budget ran out. */
        await writer.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(1, holdsWhenTheWriterGotIn);
        Assert.True(holds > holdsWhenTheWriterGotIn, $"the writer got the lock only after the pair read's last hold ({holds} holds)");
    }

    /// <summary>
    /// The lab's 6,062,585 listed rows, which a host at <paramref name="microsPerRow"/> a row reads in that many microseconds each past
    /// <paramref name="fixedCost"/> a hold: a hold's time over this store's rows, scaled to the lab's (#10330).
    /// </summary>
    private static Func<long, long, TimeSpan> LabScaledHost(TimeSpan fixedCost, double microsPerRow, double labRows = 6_062_585.0) =>
        (rows, listed) => fixedCost + TimeSpan.FromMicroseconds(rows * microsPerRow * labRows / Math.Max(1, listed));

    /// <summary>
    /// The row price a later hold of a compare's keyed read is sized at (#9994), scaled to <paramref name="labRows"/> listed rows as
    /// <see cref="LabScaledHost"/> scales a hold's time: each row the key pass listed stands for the lab's rows over the listed rows.
    /// </summary>
    private static Func<long, double> LabScaledRowPrice(double labRows = 6_062_585.0) =>
        listed => DuckDbFactCollector.PlanRegressionStatementRowMicroseconds * labRows / Math.Max(1, listed);

    [Theory]
    [InlineData(250, 2.0, 9, 5)]
    [InlineData(950, 2.5, 36, 1)]
    public async Task APairReadOnASlowHost_TakesNoHoldEstimatedPastTheParkTail_AndSplits_AtTheProductionFixedCost(
        int fixedMs, double microsPerRow, int expectedHolds, int secondHoldDatabases)
    {
        /* #10330: forty databases of equal rows, the lab's count, and a host whose rows cost the slow-host lab regime's rate scaled to
           the lab's rows: 2 us a row on the derived path and 2.5 us with every derived file removed, at each path's own fixed cost a hold.
           The first hold has spent its one-hold limit when its statement starts, so it reads the smallest database alone. What is left
           is estimated past the writers' park tail at the rate that hold measured, so the read splits. #9994: each next hold takes the
           more of what that rate less the fixed cost allows for the production target and of the row price scaled to the lab's rows
           (5 databases derived, where the rate allows 3, and 1 raw), until what is left is estimated inside the tail. Every hold, at the
           rate it measured, ends inside the tail. */
        Seed(Regresses.InBoth, queries: 40, databases: 40);
        var fixedCost = TimeSpan.FromMilliseconds(fixedMs);
        var host = LabScaledHost(fixedCost, microsPerRow);
        var longest = TimeSpan.Zero;
        /* Each hold's rows, as it is reported and as the next hold is sized from it: two entries a hold. */
        var holdRows = new List<long>();
        DuckDbFactCollector.SetRowPriceForTests(LabScaledRowPrice());
        DuckDbFactCollector.SetHoldFixedCostForTests(fixedCost);
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((rows, listed) =>
        {
            holdRows.Add(rows);
            var held = host(rows, listed);
            if (held > longest) longest = held;
            return held;
        });
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var holds = 0;
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref holds),
        };

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRowPriceForTests(null);
        }

        Assert.Equal(expectedHolds, holds);
        Assert.Equal(2 * expectedHolds, holdRows.Count);
        Assert.Equal(secondHoldDatabases * holdRows[0], holdRows[2]);
        Assert.True(longest <= DuckDbFactCollector.PlanRegressionOneHoldCeiling, $"a hold took {longest} at the host's rate");
        var first = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("splits the rest after hold 1, decided by the measured rate", first, StringComparison.Ordinal);
        Assert.Contains($"at {fixedMs} ms a hold", first, StringComparison.Ordinal);
        Assert.Contains("past the writers' configured park tail of 4000 ms", first, StringComparison.Ordinal);
        Assert.Contains(lines, l => l.Contains($"reads the rest in one hold after hold {expectedHolds - 1},", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ABudgetedWriterThatArrivesAtTheStartOfASlowHostsPairRead_GetsTheLockBetweenItsHolds_AtTheProductionFixedCost()
    {
        /* #10330: the production target and the derived path's own fixed cost a hold, on a host whose rows cost the slow-host lab
           regime's 2 us each, scaled to the lab's rows. The first hold has spent its one-hold limit when its statement starts, so it
           reads the smallest database alone, and what is left is estimated past the writers' park tail at the rate that hold measured,
           so the read splits. The writer arrives inside that first hold with the 5 s budget of the housekeeping writers and parks at
           once, so it gets the lock where the first hold ends and the next hold waits for it. */
        Seed(Regresses.InBoth, queries: 20, databases: 3);
        DuckDbFactCollector.SetHoldFixedCostForTests(null);
        DuckDbFactCollector.SetRowPriceForTests(LabScaledRowPrice());
        DuckDbFactCollector.SetHoldTimeForTests(LabScaledHost(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, 2.0));
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        var budget = TimeSpan.FromSeconds(5);
        _duckDb.WriteLockParkTail = budget;
        var holds = 0;
        var holdsWhenTheWriterGotIn = -1;
        Task? writer = null;
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            InPlanRegressionComparePairHoldForTests = () =>
            {
                if (Interlocked.Increment(ref holds) != 1) return;
                writer = Task.Run(() =>
                {
                    using var held = _duckDb.AcquireWriteLock(budget);
                    holdsWhenTheWriterGotIn = Volatile.Read(ref holds);
                });
                /* Parked and queued on the lock, as above. Up to 30 s, a hang guard only. */
                TestWait.WaitUntil(
                    () => _duckDb.ParkedWriterCountForTests > 0 && DuckDbInitializer.WaitingWriteCountForTests > 0,
                    TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(5), "the writer parked behind the pair read");
            },
        };

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            DuckDbFactCollector.SetRowPriceForTests(null);
        }

        Assert.NotNull(writer);
        /* Throws when the writer's budget ran out. */
        await writer.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(1, holdsWhenTheWriterGotIn);
        Assert.True(holds > holdsWhenTheWriterGotIn, $"the writer got the lock only after the pair read's last hold ({holds} holds)");
    }

    [Fact]
    public async Task APairReadWithTheShippedParkTail_ReadsTheRestInOneHoldOnlyInsideTheConfiguredTail()
    {
        /* #10330: the shipped 1 s tail on this store, forty databases at the lab build box's 0.29 us a row scaled to the lab's rows, at the
           derived path's fixed cost. Each hold's time is noted as a read hold, as a real hold's is when it lets its lock go, so the tail a
           writer parks for follows the holds as it does in production. What is left after a hold goes in one final hold only when it is
           estimated inside the configured 1 s tail, whatever the holds before it have done to the adaptive tail: the first hold reads one
           database (294 ms), the second 14 (865 ms), the third 23 (1,261 ms), and the two left, estimated at 382 ms, go in a fourth. The
           measured rate sizes every later hold, as it allows more rows than the row price scaled to the lab's rows (5 databases). The
           store's reads note no wall-clock hold, so the tail follows the given times only. */
        _duckDb.NotesNoMeasuredReadHoldForTests = true;
        Seed(Regresses.InBoth, queries: 40, databases: 40);
        _duckDb.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        var host = LabScaledHost(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, 0.29);
        var holdTimes = new List<TimeSpan>();
        var holds = 0;
        DuckDbFactCollector.SetRowPriceForTests(LabScaledRowPrice());
        DuckDbFactCollector.SetHoldFixedCostForTests(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost);
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((rows, listed) =>
        {
            var held = host(rows, listed);
            holdTimes.Add(held);
            _duckDb.RecordReadHold(held);
            return held;
        });
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref holds),
        };

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRowPriceForTests(null);
        }

        /* Two times a hold: as it is reported and as the next hold is sized from it. */
        Assert.Equal(4, holds);
        Assert.Equal(2 * holds, holdTimes.Count);
        var last = holdTimes[^1];
        Assert.True(last <= DuckDbInitializer.DefaultWriteLockParkTail, $"the hold that read the rest took {last}, past the configured 1 s tail");
        var first = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("splits the rest after hold 1, decided by the measured rate", first, StringComparison.Ordinal);
        Assert.Contains(lines, l => l.Contains($"reads the rest in one hold after hold {holds - 1},", StringComparison.Ordinal));
        var remainderLines = lines.Where(l => l.Contains("decided by the measured rate", StringComparison.Ordinal)).ToList();
        Assert.Equal(2, remainderLines.Count);
        Assert.All(remainderLines, l => Assert.Contains("the writers' configured park tail of 1000 ms", l, StringComparison.Ordinal));
    }

    /// <summary>
    /// A compare's pair read over <paramref name="databases"/> databases of equal rows at the shipped 1 s park tail and the derived path's
    /// fixed cost, whose holds take the times <paramref name="holdTime"/> gives from the hold's number (from 1) and the databases it
    /// reads (#10330). The first hold has spent its one-hold limit when its statement starts, so it reads one database alone. The store's
    /// reads note no wall-clock hold: each hold's time is noted as a read hold when the next hold starts, after the read has set what is
    /// left against its ceiling, as a real hold's is when it lets its lock go. <paramref name="otherReadersHold"/>, when given, is noted
    /// before the read, as another reader's recent hold. The row price is scaled to the lab's rows (#9994), under what the given times
    /// allow, so the times size the holds. Returns each hold's time, the park tail a housekeeping writer reads while each hold runs, and
    /// the hold lines.
    /// </summary>
    private async Task<(List<TimeSpan> HoldTimes, List<TimeSpan> Tails, List<string> Lines)> ReadAtGivenHoldTimes(
        int databases, Func<int, double, TimeSpan> holdTime, TimeSpan? otherReadersHold = null)
    {
        _duckDb.NotesNoMeasuredReadHoldForTests = true;
        Seed(Regresses.InBoth, queries: databases, databases: databases);
        _duckDb.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        if (otherReadersHold is { } other) _duckDb.RecordReadHold(other);
        var holdTimes = new List<TimeSpan>();
        var tails = new List<TimeSpan>();
        DuckDbFactCollector.SetRowPriceForTests(LabScaledRowPrice());
        DuckDbFactCollector.SetHoldFixedCostForTests(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost);
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((rows, listed) =>
        {
            var held = holdTime(tails.Count, rows * (double)databases / Math.Max(1, listed));
            if (holdTimes.Count < tails.Count) holdTimes.Add(held);
            return held;
        });
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            InPlanRegressionComparePairHoldForTests = () =>
            {
                if (holdTimes.Count > 0 && holdTimes.Count == tails.Count) _duckDb.RecordReadHold(holdTimes[^1]);
                tails.Add(_duckDb.EffectiveWriteLockParkTail(LocalDataService.DefaultWriteLockBudget));
            },
        };

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRowPriceForTests(null);
        }

        Assert.Equal(tails.Count, holdTimes.Count);
        return (holdTimes, tails, lines);
    }

    /// <summary>
    /// The review's case (#10330): the first hold reads one database in 500 ms, so the second is sized for four, and the second runs 3 s,
    /// 687.5 ms a database. The three databases left are estimated at 3,344 ms at that rate times the margin. A ceiling that counts the
    /// 3 s hold just taken would be 3.75 s and read them in one hold of 2,313 ms.
    /// </summary>
    private static TimeSpan ThreeSecondSecondHold(int hold, double databasesRead) =>
        DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost + TimeSpan.FromMilliseconds(databasesRead * (hold == 1 ? 250 : 687.5));

    [Fact]
    public async Task AThreeSecondHoldNotYetNoted_DoesNotRaiseTheCeiling_SoARemainderEstimatedPastTheConfiguredTailSplits()
    {
        /* #10330: the shipped 1 s tail, eight databases. The 3 s second hold has not let its lock go when the read sets what is left
           against the ceiling, so nothing has noted it, and the ceiling is the configured 1 s tail. The three databases left, estimated at
           3,344 ms, split: a database a hold at that rate, five holds in all, and no hold after the second reads the rest. */
        var (holdTimes, _, lines) = await ReadAtGivenHoldTimes(8, ThreeSecondSecondHold);

        Assert.Equal(TimeSpan.FromSeconds(3), holdTimes[1]);
        Assert.Equal(5, holdTimes.Count);
        Assert.DoesNotContain(lines, l => l.Contains("reads the rest in one hold after hold 2,", StringComparison.Ordinal));
        var first = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("splits the rest after hold 1, decided by the measured rate", first, StringComparison.Ordinal);
        Assert.Contains("past the writers' configured park tail of 1000 ms", first, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARemainderInsideATailAnotherReaderRaised_ButPastTheConfiguredTail_Splits()
    {
        /* #10330: the shipped 1 s tail, and another reader's 2 s hold noted a moment before, so the tail a writer reads is 2.5 s. Three
           databases. The first reads one in 650 ms, 400 ms a database past the fixed cost, so the two left are estimated at 1,450 ms:
           inside the 2.5 s tail, past the configured 1 s. A writer that was polling before that reader's hold raised the tail has only
           what is left of its budget, so the rest splits. */
        var (_, tails, lines) = await ReadAtGivenHoldTimes(
            3,
            (_, databasesRead) => DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost + TimeSpan.FromMilliseconds(databasesRead * 400),
            otherReadersHold: TimeSpan.FromSeconds(2));

        Assert.InRange(tails[0], TimeSpan.FromSeconds(2.499), TimeSpan.FromSeconds(2.501));
        var first = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("splits the rest after hold 1, decided by the measured rate", first, StringComparison.Ordinal);
        Assert.Contains("estimated 1450 ms, past the writers' configured park tail of 1000 ms", first, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ABudgetedWriterThatArrivesJustAfterAThreeSecondHoldStarts_GetsTheLockInsideItsBudget_AtTheHoldTimesGiven()
    {
        /* #10330: the review's case for the writer. A housekeeping writer (5 s, the shipped 1 s tail) arrives 5 ms after the 3 s second
           hold of ThreeSecondSecondHold starts. Its wait is replayed over the hold times given, as the writer runs it: readers do not
           yield to a polling writer, so each hold that starts while it polls runs whole. It polls while the deadline less the tail it
           reads during a hold is past that hold's end, parks once it is not, and a parked writer takes the lock the moment the hold in
           flight ends. Past the 3 s hold its tail is 3.75 s, so it parks with about 2 s left, and the hold in flight must end inside that.
           A final hold set against a ceiling that counts the 3 s hold reads the three databases left in 2,313 ms and the writer times out.
           Split at the configured tail, the next hold reads one database in 938 ms and the writer gets the lock when it ends. */
        var (holdTimes, tails, _) = await ReadAtGivenHoldTimes(8, ThreeSecondSecondHold);

        var budget = LocalDataService.DefaultWriteLockBudget;
        var arrives = holdTimes[0] + TimeSpan.FromMilliseconds(5);
        var deadline = arrives + budget;
        var end = TimeSpan.Zero;
        TimeSpan? gotTheLock = null;
        for (var i = 0; i < holdTimes.Count && gotTheLock is null; i++)
        {
            end += holdTimes[i];
            if (end <= arrives) continue;
            if (deadline - tails[i] <= end) gotTheLock = end;
        }

        /* A writer still polling when the read's last hold ends takes the free lock then. */
        gotTheLock ??= end;
        Assert.True(gotTheLock <= deadline, $"the writer that arrived at {arrives} got the lock at {gotTheLock}, past its deadline at {deadline}");
        Assert.Equal(DuckDbInitializer.DefaultWriteLockParkTail, tails[1]);
        Assert.InRange(tails[2], TimeSpan.FromSeconds(3.749), TimeSpan.FromSeconds(3.751));
    }

    [Fact]
    public async Task APairReadOnAHostWhoseFixedCostIsUnderTheConstant_TakesNoHoldPastTheParkTail()
    {
        /* #10330: eighty databases on a host whose fixed cost of a hold is 200 ms, under the derived path's 250 ms, and whose rows cost
           2 us each, 55 ms a database. The first hold reads one database in 255 ms, 5 ms past the constant, which as the statement's rate
           would price the 79 left at under 1 s and read them in one hold of about 4.5 s. Priced at no less than a quarter of the whole
           hold's rate they are estimated past the 4 s cap on the tail, so the read splits, and no hold it takes is past that cap. #9994:
           a later hold takes the more of what that rate and the row price scaled to the store's 2.2 million rows allow, 30 databases,
           and #10689: the second hold, sized from the first hold's rate alone, no more than that rate fits inside the one-sample limit,
           26 databases. */
        Seed(Regresses.InBoth, queries: 80, databases: 80);
        var hostFixedCost = TimeSpan.FromMilliseconds(200);
        var longest = TimeSpan.Zero;
        DuckDbFactCollector.SetRowPriceForTests(LabScaledRowPrice(2_200_000.0));
        DuckDbFactCollector.SetHoldFixedCostForTests(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost);
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((rows, listed) =>
        {
            var held = hostFixedCost + TimeSpan.FromMicroseconds(rows * 2.0 * 2_200_000.0 / Math.Max(1, listed));
            if (held > longest) longest = held;
            return held;
        });
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var holds = 0;
        var paired = new DuckDbFactCollector(_duckDb)
        {
            CostKeep = new PlanRegressionCostKeep(),
            InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref holds),
        };

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRowPriceForTests(null);
        }

        Assert.True(holds > 2, $"the read took {holds} holds");
        Assert.True(longest <= DuckDbFactCollector.PlanRegressionOneHoldCeiling, $"a hold took {longest} at the host's rate");
        var first = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("splits the rest after hold 1, decided by the measured rate", first, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EachWindow_KeepsItsOwnFirstRowsUpToTheStatementsLimit()
    {
        /* More candidates than the statement's limit in each window, in one database, so the limit is what cuts them. */
        Seed(Regresses.InBoth, queries: DuckDbFactCollector.PlanRegressionCandidateLimit + 20, databases: 1);
        var token = TestContext.Current.CancellationToken;
        var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));

        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromOneScan, oneScanTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, ownTime) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);

            Assert.Equal(DuckDbFactCollector.PlanRegressionCostCap, own.Count);
            Assert.Equal(DuckDbFactCollector.PlanRegressionCandidateLimit - DuckDbFactCollector.PlanRegressionCostCap, ownTime.LeftOut);
            Assert.Equal(own, fromOneScan);
            Assert.Equal(ownTime.LeftOut, oneScanTime.LeftOut);
        }
    }

    [Fact]
    public async Task AWindowTheKeepAlreadyHolds_IsNotReadAgain_AndTheOtherRunsItsOwnStatement()
    {
        Seed(Regresses.InBoth, queries: 6);
        var token = TestContext.Current.CancellationToken;
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var comparison = Comparison();
        var comparisonPlan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", comparison.TimeRangeStart.AddDays(-15), token);
        await collector.ReadPlanRegressionCostAsync(comparison, comparisonPlan);
        Assert.Equal(1, collector.PlanRegressionCostStatementRunsForTests);

        Assert.False(await collector.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        Assert.Equal(1, collector.PlanRegressionCostStatementRunsForTests);

        var (_, again) = await collector.ReadPlanRegressionCostAsync(Comparison(), comparisonPlan);
        Assert.True(again.FromKeep);
        var baseline = Baseline();
        var baselinePlan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", baseline.TimeRangeStart.AddDays(-15), token);
        var (_, other) = await collector.ReadPlanRegressionCostAsync(baseline, baselinePlan);
        Assert.False(other.FromKeep);
        Assert.Equal(2, collector.PlanRegressionCostStatementRunsForTests);
    }

    [Fact]
    public async Task WindowsWithDifferentSecondaryReplicaScopes_AreNotReadTogether()
    {
        Seed(Regresses.InBoth, queries: 6);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var baseline = Baseline();
        baseline.SecondaryReplicaDatabases = new HashSet<string> { "Db2" };

        Assert.False(await collector.ReadPlanRegressionCostForBothAsync(baseline, Comparison()));
        Assert.Equal(0, collector.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(0, collector.CostKeep.Count);
    }

    [Fact]
    public async Task WindowsThatShareASecondaryReplicaScope_AreReadTogether_WithoutThoseDatabases()
    {
        Seed(Regresses.InBoth, queries: 6);
        var token = TestContext.Current.CancellationToken;
        AnalysisContext Scoped(AnalysisContext context)
        {
            context.SecondaryReplicaDatabases = new HashSet<string> { "Db2" };
            return context;
        }

        var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Scoped(Baseline()), Scoped(Comparison())));

        foreach (var context in new[] { Scoped(Baseline()), Scoped(Comparison()) })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromOneScan, oneScanTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);

            Assert.True(oneScanTime.FromKeep);
            Assert.Equal(4, own.Count);
            Assert.DoesNotContain(own, c => c.DatabaseName == "Db2");
            Assert.Equal(own, fromOneScan);
        }
    }
}
