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
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: the compare's failures read takes fixed slices of collection time, and each window's rows are the rows the one statement
/// over the windows' union returns (<see cref="DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync"/>), row for row and in its
/// order, however the slices cut through an interval's snapshots. The width of a slice follows the last hold's time, from one day to
/// eight, so the read takes at most a hold for each day of the windows and never a hold for each database. Each test has a store of
/// its own.
/// </summary>
public sealed class PlanRegressionFailureSlicesTests : IDisposable
{
    private const int ServerId = 99943;
    private const string ServerName = "FailSliceSrv";

    private static readonly DateTime Now = Whole(DateTime.UtcNow);

    /// <summary>The first window ends 30 hours before the second, so the rows collected since are the second window's alone.</summary>
    private static readonly DateTime FirstEnd = Now.AddHours(-30);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly List<string> _rows = [];
    private long _nextId = 1;
    private long _nextInterval = 1;

    public PlanRegressionFailureSlicesTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static string Lit(string? s) => s is null ? "NULL" : "'" + s.Replace("'", "''") + "'";

    private static string Num(long? v) => v is null ? "NULL" : v.Value.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private static AnalysisContext Window(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-24),
        TimeRangeEnd = end,
    };

    private const string InsertColumns = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES
";

    /// <summary>
    /// One snapshot of one interval of one query and outcome. Its first execution is 30 minutes before its last unless
    /// <paramref name="firstExecution"/> says otherwise, and a snapshot of an interval names the interval's id and first execution.
    /// Snapshots take ids in the order they are added.
    /// </summary>
    private void Snapshot(string type, string database, long query, DateTime collected, DateTime lastExecution, long? executions,
        long? interval = null, DateTime? firstExecution = null)
    {
        var first = firstExecution ?? lastExecution.AddMinutes(-30);
        _rows.Add($"({_nextId++}, {Ts(collected)}, {ServerId}, {Lit(ServerName)}, {Lit(database)}, {query}, {query * 10}, {Lit(type)}, {Ts(first)}, " +
                  $"{Ts(lastExecution)}, {Lit("0xQH" + query)}, {Num(executions)}, 1000, 2000, {Lit("0xPH" + query)}, false, 0, " +
                  $"{interval ?? _nextInterval++}, {Ts(first)}, NULL, 'SELECT 1', NULL)");
    }

    /// <summary>Writes the snapshots added since the last write, and marks the store as one whose rows the reads take raw.</summary>
    private void Store()
    {
        if (_rows.Count > 0)
        {
            using (var readLock = _duckDb.AcquireReadLock())
            using (var connection = _duckDb.CreateConnection())
            {
                connection.Open();
                using var cmd = connection.CreateCommand();
                cmd.CommandText = InsertColumns + string.Join(",\n", _rows);
                cmd.ExecuteNonQuery();
            }

            _rows.Clear();
        }

        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
    }

    private sealed record Sliced(
        List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second, int Holds, int Gaps, int FirstHolds,
        DuckDbFactCollector.PlanRegressionStatementTime Time);

    /// <summary>The two windows' rows from the one statement, and from the read in slices at <paramref name="target"/>.</summary>
    private async Task<(Sliced Reference, Sliced Sliced)> ReadAsync(TimeSpan target)
    {
        Store();
        var token = TestContext.Current.CancellationToken;
        var first = Window(FirstEnd);
        var second = Window(Now);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", first.TimeRangeStart.AddDays(-14), token);

        Sliced reference;
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            var (referenceFirst, referenceSecond) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
            reference = new Sliced(referenceFirst, referenceSecond, 1, 0, 1, default);
        }

        int holds = 0, gaps = 0, firstHolds = 0;
        var (slicedFirst, slicedSecond, time) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothInSlicesAsync(
            _duckDb, first, second, plan, target, () => gaps++, () => firstHolds++, () => holds++);
        return (reference, new Sliced(slicedFirst, slicedSecond, holds, gaps, firstHolds, time));
    }

    private static PlanRegressionFailureRule.Failure Of(List<PlanRegressionFailureRule.Failure> rows, long query) =>
        Assert.Single(rows, f => f.QueryId == query);

    /// <summary>
    /// Every shape of interval the slices can cut through. A target of zero makes every slice after the first one day wide, and an
    /// hour lets a slice reach its widest. Each query below is a failure only if the read keeps the right snapshot of its interval:
    /// <list type="bullet">
    /// <item>901: an interval with a baseline snapshot three days back and a recent one in the second window alone, which supersedes it.</item>
    /// <item>902: an interval with two snapshots in the first window, the later one the winner there and the baseline of the second.</item>
    /// <item>903: two snapshots with one collection time, the larger count wins though its id is the lower.</item>
    /// <item>904: two snapshots with one collection time and count, the later id wins and its last execution is the recent one.</item>
    /// <item>905: two snapshots with one collection time, the one with no count has the later id and loses to the one with a count.</item>
    /// <item>906: a timeout interval with no count and an error interval with one.</item>
    /// <item>907: timeouts that did not rise and errors that did. 908: a rise that is not a high one.</item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(60)]
    public async Task TheSlicedRead_ReturnsTheRowsOfTheOneStatement_WhereverASliceCutsThroughAnInterval(int targetMinutes)
    {
        var firstExecution = Now.AddHours(-100);

        var k901 = _nextInterval++;
        Snapshot("Aborted", "Sales", 901, Now.AddHours(-72), Now.AddHours(-73), 50, k901, firstExecution);
        Snapshot("Aborted", "Sales", 901, Now.AddHours(-2), Now.AddHours(-3), 9, k901, firstExecution);

        var k902 = _nextInterval++;
        Snapshot("Exception", "Sales", 902, Now.AddHours(-100), Now.AddHours(-101), 4, k902, firstExecution);
        Snapshot("Exception", "Sales", 902, Now.AddHours(-40), Now.AddHours(-41), 10, k902, firstExecution);

        var k903 = _nextInterval++;
        Snapshot("Aborted", "Orders", 903, Now.AddHours(-5), Now.AddHours(-6), 12, k903, firstExecution);
        Snapshot("Aborted", "Orders", 903, Now.AddHours(-5), Now.AddHours(-6), 3, k903, firstExecution);

        var k904 = _nextInterval++;
        Snapshot("Aborted", "Orders", 904, Now.AddHours(-5), Now.AddHours(-100), 6, k904, firstExecution);
        Snapshot("Aborted", "Orders", 904, Now.AddHours(-5), Now.AddHours(-6), 6, k904, firstExecution);

        var k905 = _nextInterval++;
        Snapshot("Aborted", "Orders", 905, Now.AddHours(-5), Now.AddHours(-6), 7, k905, firstExecution);
        Snapshot("Aborted", "Orders", 905, Now.AddHours(-5), Now.AddHours(-6), null, k905, firstExecution);

        Snapshot("Aborted", "Sales", 906, Now.AddHours(-5), Now.AddHours(-6), null);
        Snapshot("Exception", "Sales", 906, Now.AddHours(-5), Now.AddHours(-6), 5);

        Snapshot("Aborted", "Sales", 907, Now.AddDays(-8), Now.AddDays(-8), 40);
        Snapshot("Aborted", "Sales", 907, Now.AddHours(-4), Now.AddHours(-5), 4);
        Snapshot("Exception", "Sales", 907, Now.AddHours(-4), Now.AddHours(-5), 6);

        Snapshot("Aborted", "Sales", 908, Now.AddDays(-9), Now.AddDays(-9), 70);
        Snapshot("Aborted", "Sales", 908, Now.AddHours(-4), Now.AddHours(-5), 12);

        /* Regular runs and a secondary store of no failure: neither is a row of either read. */
        Snapshot("Regular", "Sales", 909, Now.AddHours(-4), Now.AddHours(-5), 500);

        var (reference, sliced) = await ReadAsync(TimeSpan.FromMinutes(targetMinutes));

        /* Not vacuous: the windows differ, each holds rows, and a target of zero cuts the read into several slices. */
        Assert.NotEmpty(reference.First);
        Assert.NotEmpty(reference.Second);
        Assert.NotEqual(reference.First, reference.Second);
        Assert.InRange(sliced.Holds, targetMinutes == 0 ? 8 : 2, 20);
        Assert.Equal(new long[] { 902 }, reference.First.Select(f => f.QueryId).ToArray());
        Assert.Equal(new long[] { 901, 903, 904, 905, 906, 907, 908 }, reference.Second.Select(f => f.QueryId).Order().ToArray());

        /* What the statement returns is what the read must return, and the counts say which snapshot of each interval won. */
        Assert.Equal(9, Of(reference.Second, 901).RecentTimeouts);
        Assert.Equal(0, Of(reference.Second, 901).BaselineTimeouts);
        Assert.Equal(10, Of(reference.First, 902).RecentErrors);
        Assert.Equal(0, Of(reference.First, 902).BaselineErrors);
        Assert.Equal(12, Of(reference.Second, 903).RecentTimeouts);
        Assert.Equal(6, Of(reference.Second, 904).RecentTimeouts);
        Assert.Equal(7, Of(reference.Second, 905).RecentTimeouts);
        var q906 = Of(reference.Second, 906);
        Assert.Equal((0L, 5L, false, true), (q906.RecentTimeouts, q906.RecentErrors, q906.TimeoutsRise, q906.ErrorsRise));
        var q907 = Of(reference.Second, 907);
        Assert.Equal((4L, 40L, 6L), (q907.RecentTimeouts, q907.BaselineTimeouts, q907.RecentErrors));
        Assert.False(q907.TimeoutsRise);
        Assert.True(q907.ErrorsRise);
        var q908 = Of(reference.Second, 908);
        Assert.True(q908.TimeoutsRise);
        Assert.False(q908.TimeoutsHigh);

        Assert.Equal(reference.First, sliced.First);
        Assert.Equal(reference.Second, sliced.Second);
    }

    /// <summary>
    /// The statement's order and limit: 120 failing queries in three databases, with the same counts in each so the limit cuts between
    /// ties and the database's name and the query's id decide it. The second window holds all 120 and is cut at the limit, the first
    /// holds two databases' 80. The snapshots are spread over days, so the slices each hold some.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(60)]
    public async Task TheSlicedRead_ReturnsTheSameRowsInTheSameOrder_UpToTheLimit(int targetMinutes)
    {
        for (var q = 1; q <= 40; q++)
        {
            var executions = 8 + q % 4;
            var spread = Now.AddDays(-(2 + q % 10));
            foreach (var (database, type) in new[] { ("Archive", "Aborted"), ("Billing", "Aborted"), ("Catalog", "Exception") })
            {
                Snapshot(type, database, q, Now.AddHours(-3), Now.AddHours(-4), executions);
                Snapshot(type, database, q, spread, spread, 1);
                if (database != "Billing") Snapshot(type, database, q, FirstEnd.AddHours(-5), FirstEnd.AddHours(-6), executions);
            }
        }

        var (reference, sliced) = await ReadAsync(TimeSpan.FromMinutes(targetMinutes));

        Assert.Equal(PlanRegressionFailureRule.ReadLimit, reference.Second.Count);
        Assert.InRange(reference.First.Count, 1, PlanRegressionFailureRule.ReadLimit - 1);
        Assert.InRange(sliced.Holds, targetMinutes == 0 ? 8 : 2, 20);
        Assert.Equal(reference.First, sliced.First);
        Assert.Equal(reference.Second, sliced.Second);
        Assert.Equal(reference.Second, DuckDbFactCollector.InFailureOrder(sliced.Second));
    }

    /// <summary>
    /// A slow hold shrinks a slice to a day and no further, so the read takes at most a hold for each day of the windows and never a
    /// hold for each database: 20 databases, more than the days. A fast hold lets the slices reach eight days, so the read takes fewer
    /// holds. The test seam says how long each hold counts as having run. Each hold is a slice: the hook of the first hold runs once,
    /// the hook between two holds before each hold after the first.
    /// </summary>
    [Fact]
    public async Task ASlowHold_ShrinksTheSlicesToADay_SoTheHoldsFollowTheDaysAndNeverTheDatabases()
    {
        const int databases = 20;
        for (var d = 1; d <= databases; d++)
        {
            var spread = Now.AddDays(-(1 + d % 13));
            Snapshot("Aborted", "Tenant" + d, d, Now.AddHours(-3), Now.AddHours(-4), 5);
            Snapshot("Aborted", "Tenant" + d, d, spread, spread, 1);
        }

        var windowDays = (int)Math.Ceiling((Now - Window(FirstEnd).TimeRangeStart.AddDays(-14)).TotalDays);
        Sliced slow, fast;
        List<PlanRegressionFailureRule.Failure> referenceSecond;
        DuckDbFactCollector.SetHoldActualForTests(TimeSpan.FromSeconds(10));
        try
        {
            var read = await ReadAsync(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
            (slow, referenceSecond) = (read.Sliced, read.Reference.Second);
            DuckDbFactCollector.SetHoldActualForTests(TimeSpan.FromMilliseconds(1));
            fast = (await ReadAsync(DuckDbFactCollector.PlanRegressionComparePairHoldTarget)).Sliced;
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
        }

        Assert.True(databases > windowDays + 1, "the store has more databases than the windows have days");
        Assert.InRange(slow.Holds, 2, windowDays + 1);
        Assert.True(fast.Holds < slow.Holds, $"fast holds {fast.Holds} are not fewer than slow holds {slow.Holds}");
        Assert.InRange(fast.Holds, 1, 4);
        foreach (var read in new[] { slow, fast })
        {
            Assert.Equal(1, read.FirstHolds);
            Assert.Equal(read.Holds - 1, read.Gaps);
            Assert.Equal(databases, read.Second.Count);
            Assert.Equal(referenceSecond, read.Second);
        }
    }

    /// <summary>A store with no failure still runs its statement, which returns no row, and each window's answer is empty.</summary>
    [Fact]
    public async Task AStoreWithNoFailure_RunsItsStatement_AndReturnsNoRow()
    {
        Snapshot("Regular", "Sales", 1, Now.AddHours(-4), Now.AddHours(-5), 500);

        var (reference, sliced) = await ReadAsync(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);

        Assert.Empty(reference.First);
        Assert.Empty(reference.Second);
        Assert.Empty(sliced.First);
        Assert.Empty(sliced.Second);
        Assert.True(sliced.Holds >= 1, "no statement ran");
    }
}
