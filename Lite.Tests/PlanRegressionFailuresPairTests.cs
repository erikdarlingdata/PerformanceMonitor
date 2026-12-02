/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: the failures of a compare's two windows are read in one scan, beside the cost read. Each window's rows are the
/// rows its own read returns, whatever the other window holds: a failure in both windows, in only one of them, in neither, an
/// interval whose newest snapshot was collected after the first window's end, a query whose baseline exists only in the second
/// window, and a secondary-replica scope.
/// </summary>
public sealed class PlanRegressionFailuresPairTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 99942;
    private const string ServerName = "FailPairSrv";

    private static readonly DateTime SecondEnd =
        DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static readonly DateTime FirstEnd = SecondEnd.AddHours(-3);

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private long _nextInterval = 1;

    public PlanRegressionFailuresPairTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    private static AnalysisContext Window(DateTime end, IReadOnlySet<string>? secondaries = null) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-1),
        TimeRangeEnd = end,
        SecondaryReplicaDatabases = secondaries,
    };

    /// <summary>The two windows' rows from their own reads, and from the one read of both.</summary>
    private async Task<(
        List<PlanRegressionFailureRule.Failure> FirstOwn, List<PlanRegressionFailureRule.Failure> SecondOwn,
        List<PlanRegressionFailureRule.Failure> FirstMerged, List<PlanRegressionFailureRule.Failure> SecondMerged)> ReadAsync(IReadOnlySet<string>? secondaries = null)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Window(FirstEnd, secondaries);
        var second = Window(SecondEnd, secondaries);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", FirstEnd.AddHours(-1).AddDays(-14), token);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var firstOwn = await DuckDbFactCollector.ReadPlanRegressionFailuresAsync(connection, first, plan);
        var secondOwn = await DuckDbFactCollector.ReadPlanRegressionFailuresAsync(connection, second, plan);
        var (firstMerged, secondMerged) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
        return (firstOwn, secondOwn, firstMerged, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_ReturnsEachWindowsOwnRows_ForFailuresInOneWindowOrBothOrNeither()
    {
        /* Both windows: Q1 times out in the recent day of each, with a newer snapshot of another interval that only the second window holds. */
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        /* Only the second window: Q2's errors were collected after the first window's end. */
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* Only the first window: Q3 has no baseline there, and a heavy one in the second window, collected after the first's end. */
        await SeedAsync("Aborted", "FailDb1", 3, 10, lastExecution: FirstEnd.AddHours(-5), collected: FirstEnd.AddHours(-4));
        await SeedAsync("Aborted", "FailDb1", 3, 5000, lastExecution: SecondEnd.AddDays(-5), collected: FirstEnd.AddHours(1));
        /* The same interval in two snapshots: the first window holds the older, the second the newer. */
        var interval = _nextInterval++;
        await SeedAsync("Exception", "FailDb2", 4, 4, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2), interval: interval);
        await SeedAsync("Exception", "FailDb2", 4, 9, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(1), interval: interval);
        /* Below the minimum in both windows, and a Regular run that is no failure at all. */
        await SeedAsync("Aborted", "FailDb2", 5, 2, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb2", 6, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        /* Not vacuous: the windows differ, and each holds rows. */
        Assert.NotEmpty(firstOwn);
        Assert.NotEmpty(secondOwn);
        Assert.NotEqual(firstOwn, secondOwn);
        Assert.Equal([1L, 3L, 4L], firstOwn.Select(f => f.QueryId).Order());
        Assert.Equal([1L, 2L, 4L], secondOwn.Select(f => f.QueryId).Order());
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_ReturnsNothing_WhenNeitherWindowHasAFailure()
    {
        await SeedAsync("Regular", "FailDb1", 1, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 2, 2, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        Assert.Empty(firstOwn);
        Assert.Empty(secondOwn);
        Assert.Empty(firstMerged);
        Assert.Empty(secondMerged);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheOneReadOfBothWindows_ReturnsTheRowsOfTheOneWindowThatHasAFailure(bool inTheFirstWindow)
    {
        await SeedAsync("Aborted", "FailDb1", 1, 8,
            lastExecution: inTheFirstWindow ? FirstEnd.AddHours(-2) : SecondEnd.AddHours(-2),
            collected: inTheFirstWindow ? FirstEnd.AddHours(-2) : SecondEnd.AddHours(-1));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        /* A failure of the first window is collected before its end, so the second window holds it too. */
        Assert.Equal(inTheFirstWindow, firstOwn.Count == 1);
        Assert.Single(secondOwn);
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_SkipsTheSecondaryReplicaDatabases_AsTheOwnReadsDo()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb2", 2, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Exception", "FailDb3", 3, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync(new HashSet<string> { "FailDb2", "FailDb3" });

        Assert.Equal([1L], firstOwn.Select(f => f.QueryId));
        Assert.Equal([1L], secondOwn.Select(f => f.QueryId));
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    /// <summary>
    /// A compare's windows take their failures from the one read: each window's PLAN_REGRESSION fact is the fact the window's own pass
    /// builds from its own read. With the two-window cost read on, the one read runs once, beside the cost read, and no window reads
    /// its own. With it off, each window reads its own and the facts are the same.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompare_HandsEachWindowItsOwnFailures_FromTheOneRead(bool pairCostReads)
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* A Regular run, so the two-window cost read has a database to hold the store for. */
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var own = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var firstOwn = Assert.Single(await own.CollectFactsAsync(Window(FirstEnd)), f => f.Key == "PLAN_REGRESSION");
        var secondOwn = Assert.Single(await own.CollectFactsAsync(Window(SecondEnd)), f => f.Key == "PLAN_REGRESSION");

        var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var (firstFacts, secondFacts) = await paired.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");

        Assert.NotEqual(firstOwn.Metadata, secondOwn.Metadata);
        Assert.Equal(firstOwn.Value, firstPaired.Value);
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Value, secondPaired.Value);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);

        Assert.Equal(pairCostReads ? 1 : 0, paired.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(pairCostReads ? 0 : 2, paired.PlanRegressionFailureOwnReadsForTests);
    }

    /// <summary>
    /// The one failures read and the cost read's first hold have the store's read lock at the same time. Each hold waits inside itself
    /// for the other to be open, so a failures read that ran before the cost read's hold, or after it, never meets that hold: the wait
    /// ends without the other side and the test fails on it. The read count is still one, and no window reads its own.
    /// </summary>
    [Fact]
    public async Task TheOneFailuresRead_HoldsTheStoreAtTheSameTimeAsTheCostReadsHold()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* A Regular run, so the two-window cost read has a database to hold the store for. */
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var costHoldOpen = new System.Threading.ManualResetEventSlim();
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        var otherSideMet = new List<bool>();
        collector.InPlanRegressionComparePairHoldForTests = () =>
        {
            costHoldOpen.Set();
            var met = failuresHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (otherSideMet) otherSideMet.Add(met);
        };
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            var met = costHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (otherSideMet) otherSideMet.Add(met);
        };

        await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);

        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);
        Assert.Equal(2, otherSideMet.Count);
        Assert.All(otherSideMet, met => Assert.True(met, "a hold ended its wait without the other read's hold open"));
    }

    /// <summary>The compare's two windows, both under one pass token as a pass's contexts are.</summary>
    private static (AnalysisContext First, AnalysisContext Second) WindowsUnder(System.Threading.CancellationToken pass)
    {
        var first = Window(FirstEnd);
        first.CancellationToken = pass;
        var second = Window(SecondEnd);
        second.CancellationToken = pass;
        return (first, second);
    }

    /// <summary>
    /// What the two-window cost read of a compare ends with: the value it returns or the exception it throws, and a sentence for a
    /// failed assertion.
    /// </summary>
    private static async Task<(Exception? Thrown, string Ended)> EndOfTheCompareAsync(DuckDbFactCollector collector, AnalysisContext first, AnalysisContext second)
    {
        var call = collector.ReadPlanRegressionCostForBothAsync(first, second, new DuckDbFactCollector.CompareOverlap(first));
        var thrown = await Record.ExceptionAsync(() => call);
        return (thrown, thrown is null ? $"returned {await call}" : $"threw {thrown.GetType().Name}: {thrown.Message}");
    }

    /// <summary>
    /// A cost read that fails with a fault of its own after the pass token has fired, while the failures read beside it is abandoned
    /// by that token. The call does not return false under a fired token: it lets the failures read's abandonment through, as every
    /// other catch of the fact collector does. The cost read fails before it takes its lock, so what it ends with is its own fault.
    /// </summary>
    [Fact]
    public async Task ACostReadThatFaultsAfterThePassTokenFired_LetsTheFailuresReadsAbandonmentThrough_NeverReturnsFalse()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        using var passFired = new System.Threading.ManualResetEventSlim();
        var met = new List<bool>();
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            var fired = passFired.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(fired);
            pass.Token.ThrowIfCancellationRequested();
        };
        collector.ComparePairReadInFlightForTests = () =>
        {
            var open = failuresHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(open);
            pass.Cancel();
            passFired.Set();
            throw new InvalidOperationException("the cost read failed");
        };

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        Assert.All(met, ok => Assert.True(ok, "a read waited for the other without it arriving"));
        Assert.Equal(2, met.Count);
        Assert.True(thrown is OperationCanceledException, $"the call {ended} under a fired pass token");
    }

    /// <summary>
    /// A cost read that is abandoned while the failures read beside it holds the store. The call ends with what the failures read ends
    /// with, which it can only know once that read has ended, and a read ends after it lets go of its hold: no read of the call outlives
    /// it. The two reads end with an abandonment each, told apart by their messages.
    /// </summary>
    [Fact]
    public async Task ACostReadThatIsAbandoned_EndsOnlyWhenTheFailuresReadHasLetGoOfItsHold()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        using var costAbandoned = new System.Threading.ManualResetEventSlim();
        var met = new List<bool>();
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            var abandoned = costAbandoned.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(abandoned);
            throw new OperationCanceledException("the failures read was abandoned", pass.Token);
        };
        collector.ComparePairReadInFlightForTests = () =>
        {
            var open = failuresHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(open);
            pass.Cancel();
            costAbandoned.Set();
            throw new OperationCanceledException("the cost read was abandoned", pass.Token);
        };

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        Assert.All(met, ok => Assert.True(ok, "a read waited for the other without it arriving"));
        Assert.Equal(2, met.Count);
        Assert.True(thrown is OperationCanceledException && thrown.Message == "the failures read was abandoned",
            $"the call {ended}, not the end of the failures read it has to wait for");
    }

    /// <summary>
    /// A cost read that ends normally, its rows kept, while the pass token fires inside the failures read's hold. The failures read is
    /// abandoned, and the call lets that abandonment through instead of returning true under a fired token.
    /// </summary>
    [Fact]
    public async Task ACostReadThatEndsNormally_LetsTheFailuresReadsAbandonmentThrough_NeverReturnsTrue()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var costKept = false;
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            /* The cost read keeps both windows' rows when its statement has ended: the token fires after that, so the cost read has
               ended normally and the failures read is the one abandoned. A hang guard bounds the wait. */
            costKept = System.Threading.SpinWait.SpinUntil(() => collector.CostKeep.Count >= 2, TimeSpan.FromSeconds(30));
            pass.Cancel();
            pass.Token.ThrowIfCancellationRequested();
        };

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        Assert.True(costKept, "the cost read never kept its rows");
        Assert.True(thrown is OperationCanceledException, $"the call {ended} under a fired pass token");
    }

    /// <summary>One interval of one query and outcome, one snapshot. Its first execution is 30 minutes before its last.</summary>
    private async Task SeedAsync(string type, string database, long queryId, long executions, DateTime lastExecution, DateTime collected, long? interval = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        var id = _nextId++;
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1000, 2000, $13, false, 0, $14, $9, NULL, 'SELECT 1', NULL)";
        cmd.Parameters.Add(new DuckDBParameter { Value = id });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId * 10 });
        cmd.Parameters.Add(new DuckDBParameter { Value = type });
        cmd.Parameters.Add(new DuckDBParameter { Value = lastExecution.AddMinutes(-30) });
        cmd.Parameters.Add(new DuckDBParameter { Value = lastExecution });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xQH" + queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xPH" + queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = interval ?? _nextInterval++ });
        await cmd.ExecuteNonQueryAsync();
    }
}
