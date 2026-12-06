using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: the two-window statement runs its per-interval aggregate only for the intervals that more than one row of the scan holds, and
/// passes every other interval's one row through. Every read here is held to the statement that aggregates every row
/// (<see cref="DuckDbFactCollector.PlanRegressionCostPairFullDedupeSql"/>), and the values a double count would move are asserted.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private const long ReopenedCpu = 400_000;
    private const long CheapCpu = 20_000;

    /// <summary>The first archive file holds the rows collected before this, the second the rows before <see cref="SecondCut"/>.</summary>
    private static DateTime FirstCut => Now.AddHours(-2).AddMinutes(-30);

    private static DateTime SecondCut => Now.AddMinutes(-90);

    private sealed record OverlapRead(
        List<DuckDbFactCollector.WindowedPlanRegression> FullDedupeRaw, List<DuckDbFactCollector.WindowedPlanRegression> FullDedupeReduced,
        List<DuckDbFactCollector.WindowedPlanRegression> OverlapRaw, List<DuckDbFactCollector.WindowedPlanRegression> OverlapReduced,
        long RepeatedKeys);

    /// <summary>
    /// A query whose every interval is collected twice, as an open interval is: the first snapshot (30 executions) when it ran, the second
    /// (60) at <paramref name="secondAt"/>. A cheap plan in two old intervals and a costly plan in two recent ones. The windows end two
    /// hours ago and now, so a second snapshot at <paramref name="secondAt"/> after the first window's end is a row of the second only.
    /// </summary>
    private (List<Row> First, List<Row> Second) Reopened(long q, string database, DateTime secondAt, string? role = null)
    {
        var first = new List<Row>();
        var second = new List<Row>();
        for (var interval = 0; interval < 2; interval++)
        {
            var coldLast = Old.AddHours(interval);
            var costlyLast = Now.AddHours(-3).AddMinutes(interval * 10);
            first.Add(new Row(_nextId++, coldLast.AddMinutes(1), 30, q, q * 10 + 1, "0xCHEAP" + q, CheapCpu, 1 + interval, coldLast, database, role));
            second.Add(new Row(_nextId++, secondAt.AddMinutes(interval), 60, q, q * 10 + 1, "0xCHEAP" + q, CheapCpu, 1 + interval, coldLast, database, role));
            first.Add(new Row(_nextId++, costlyLast.AddMinutes(1), 30, q, q * 10 + 2, "0xCOSTLY" + q, ReopenedCpu, 11 + interval, costlyLast, database, role));
            second.Add(new Row(_nextId++, secondAt.AddMinutes(interval), 60, q, q * 10 + 2, "0xCOSTLY" + q, ReopenedCpu, 11 + interval, costlyLast, database, role));
        }

        return (first, second);
    }

    private (List<Row> First, List<Row> Second) ReopenedQueries(bool withBase)
    {
        var first = new List<Row>();
        var second = new List<Row>();
        if (withBase) SeedBase(first);
        var secondAt = Now.AddMinutes(-95);
        foreach (var (q, database, role) in new (long, string, string?)[] { (21, "Db1", null), (22, "Db2", null), (23, "Db1", "PRIMARY") })
        {
            var (f, s) = Reopened(q, database, secondAt, role);
            first.AddRange(f);
            second.AddRange(s);
        }

        return (first, second);
    }

    /// <summary>
    /// Stores <paramref name="first"/> and <paramref name="second"/> in the two sources <paramref name="arrangement"/> names, left and
    /// right: <c>derived</c> (an archive file with its derived file), <c>raw</c> (an archive file with none), <c>hot</c> (the hot
    /// table, merged into the newest table) and <c>pending</c> (committed after the last refresh).
    /// </summary>
    private async Task<DuckDbInitializer> OverlapStoreAsync(string arrangement, List<Row> first, List<Row> second)
    {
        var parts = arrangement.Split('+');
        var (left, right) = (parts[0], parts[1]);
        var store = await NewStoreAsync();
        if (right == "pending")
        {
            Publish(store, first);
            await RefreshAsync(store);
            await ArchiveBeforeAsync(store, FirstCut, "20260101_000000_query_store_stats.parquet");
            if (left == "derived") await ReconcileAsync(store);
            Publish(store, second);
            Assert.True(Scalar(store, $"SELECT count(*) FROM {QueryStoreIntervalNewestSql.PendingTable}") > 0);
        }
        else
        {
            Publish(store, first.Concat(second));
            await RefreshAsync(store);
            await ArchiveBeforeAsync(store, FirstCut, "20260101_000000_query_store_stats.parquet");
            if (left == "derived") await ReconcileAsync(store);
            if (right is "derived" or "raw")
            {
                await ArchiveBeforeAsync(store, SecondCut, "20260102_000000_query_store_stats.parquet");
                if (right == "derived") await ReconcileAsync(store);
            }
        }

        await store.CreateArchiveViewsAsync();
        return store;
    }

    private static async Task<OverlapRead> ReadOverlapAsync(DuckDbInitializer store, bool batched, DateTime? firstEnd = null, DateTime? secondEnd = null)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(secondEnd ?? Now);
        var first = Scan(firstEnd ?? Now.AddHours(-2));
        var second = Scan(secondEnd ?? Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
        IReadOnlyList<QueryStoreReducedSource.Window> windows =
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)];

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        List<DuckDbFactCollector.WindowedPlanRegression> fullDedupeRaw;
        List<DuckDbFactCollector.WindowedPlanRegression> overlapRaw;
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            fullDedupeRaw = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(
                connection, context, plan, null, both, first, second, null, DuckDbFactCollector.PlanRegressionCostPairFullDedupeSql);
            overlapRaw = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        }

        async Task<List<DuckDbFactCollector.WindowedPlanRegression>> ReducedAsync(string sql)
        {
            var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
                store, context, plan,
                (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source, sql),
                null, null, batched ? TimeSpan.FromTicks(1) : null, both, windows);
            return Cut(rows);
        }

        long repeated;
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            repeated = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId, windows, async source =>
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"SELECT count(*) FROM (SELECT 1 FROM /*QSS*/v_query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND last_execution_time >= $2 AND collection_time <= $3
GROUP BY database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time HAVING count(*) > 1)";
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
                cmd.CommandText = plan.Apply(source.Apply(cmd, cmd.CommandText));
                return Convert.ToInt64(await cmd.ExecuteScalarAsync(token));
            }, token);
        }

        return new OverlapRead(
            Cut(fullDedupeRaw), await ReducedAsync(DuckDbFactCollector.PlanRegressionCostPairFullDedupeSql), Cut(overlapRaw),
            await ReducedAsync(DuckDbFactCollector.PlanRegressionCostPairSql), repeated);
    }

    /// <summary>
    /// The four reads (the full aggregate and the overlap pass, over every raw row and over the reduced source) return the same rows,
    /// not vacuously, and the reopened queries show the executions of the newest snapshot of each interval only.
    /// </summary>
    private static void AssertOverlapReadsTheFullDedupe(OverlapRead read, bool repeated, params long[] reopenedQueries)
    {
        Assert.Equal(read.FullDedupeRaw, read.FullDedupeReduced);
        Assert.Equal(read.FullDedupeRaw, read.OverlapRaw);
        Assert.Equal(read.FullDedupeRaw, read.OverlapReduced);
        Assert.Equal(repeated, read.RepeatedKeys > 0);
        Assert.Contains(read.OverlapReduced, r => r.Window == 0);
        Assert.Contains(read.OverlapReduced, r => r.Window == 1);

        /* The costly plan's executions are the newest snapshot's of each of two intervals, 60 each in the second window. The first window
           ends before the second snapshots, so it holds the 30 of each interval's first. A snapshot counted beside its newer copy shows as 90. */
        foreach (var q in reopenedQueries)
        {
            var secondWindow = read.OverlapReduced.Single(r => r.Window == 1 && r.Row.Candidate.QueryId == q).Row;
            var firstWindow = read.OverlapReduced.Single(r => r.Window == 0 && r.Row.Candidate.QueryId == q).Row;
            Assert.Equal((ReopenedCpu - CheapCpu) * 120.0, secondWindow.LostCpu);
            Assert.Equal((ReopenedCpu - CheapCpu) * 60.0, firstWindow.LostCpu);
        }
    }

    /// <summary>
    /// A key held by each pair of sources: two derived files that meet at an open interval, a derived file and a raw file, a derived
    /// file and the hot table, a derived file and the pending rows, a raw file and the hot table. Queries that no two sources share sit
    /// beside them, and the reads are one statement and one statement per database.
    /// </summary>
    [Theory]
    [InlineData("derived+derived", false)]
    [InlineData("derived+derived", true)]
    [InlineData("derived+raw", false)]
    [InlineData("derived+raw", true)]
    [InlineData("derived+hot", false)]
    [InlineData("derived+hot", true)]
    [InlineData("derived+pending", false)]
    [InlineData("derived+pending", true)]
    [InlineData("raw+hot", false)]
    [InlineData("raw+hot", true)]
    public async Task AKeyHeldByTwoSources_IsCollapsedToItsNewestRow_BesideKeysHeldOnce(string arrangement, bool batched)
    {
        var (first, second) = ReopenedQueries(withBase: true);
        var store = await OverlapStoreAsync(arrangement, first, second);

        var read = await ReadOverlapAsync(store, batched);

        AssertOverlapReadsTheFullDedupe(read, repeated: true, 21, 22, 23);
        Assert.Contains(read.OverlapReduced, r => r.Row.Candidate.QueryId == 1);
    }

    /// <summary>Every key of every query is held twice, so the pass collapses every interval and passes none through.</summary>
    [Theory]
    [InlineData("derived+derived")]
    [InlineData("derived+hot")]
    public async Task EveryKeyHeldTwice_IsCollapsed_AndNothingPassesThrough(string arrangement)
    {
        var (first, second) = ReopenedQueries(withBase: false);
        var store = await OverlapStoreAsync(arrangement, first, second);

        var read = await ReadOverlapAsync(store, batched: false);

        AssertOverlapReadsTheFullDedupe(read, repeated: true, 21, 22, 23);
        /* 3 queries, 4 intervals each, every one of them held twice by the scan. */
        Assert.Equal(12, read.RepeatedKeys);
    }

    /// <summary>No key is held twice: every archive file has its derived file (one row per key) and the hot table is empty.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WhenNoKeyIsHeldTwice_EveryRowPassesThrough_ToTheFullDedupesRows(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(ReopenedQueries(withBase: false).First);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddMinutes(1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        await store.CreateArchiveViewsAsync();

        var read = await ReadOverlapAsync(store, batched);

        Assert.Equal(0, read.RepeatedKeys);
        Assert.Equal(read.FullDedupeRaw, read.FullDedupeReduced);
        Assert.Equal(read.FullDedupeRaw, read.OverlapRaw);
        Assert.Equal(read.FullDedupeRaw, read.OverlapReduced);
        Assert.True(read.OverlapReduced.Count(r => r.Window == 1) >= 7, $"the second window returned {read.OverlapReduced.Count(r => r.Window == 1)} rows");
    }

    /// <summary>
    /// A repeated key whose second row sits exactly at a window's end or one second past it, and one whose rows straddle the window's
    /// start (<c>last_execution_time</c> equal to it, and one second before it). The window tests are inclusive at both edges, so the
    /// repeated key's rows pass one window and not the other.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARepeatedKey_AtTheWindowEdges_ReadsTheFullDedupesRows(bool batched)
    {
        var firstEnd = Now.AddHours(-2);
        var firstStart = Scan(firstEnd).ScanStart;
        var first = new List<Row>();
        var second = new List<Row>();
        SeedBase(first);
        foreach (var (q, edge) in new[] { (24L, firstEnd), (25L, firstEnd.AddSeconds(1)) })
        {
            first.AddRange(Query(q));
            first.Add(Snapshot(q, 11, Now.AddHours(-3), Recent, 700_000, 40));
            second.Add(Snapshot(q, 11, edge, Recent, 900_000, 50));
        }

        first.AddRange(Query(26));
        first.Add(Snapshot(26, 11, Now.AddHours(-3), firstStart, 700_000, 40));
        second.Add(Snapshot(26, 11, Now.AddHours(-2).AddMinutes(-10), firstStart.AddSeconds(-1), 900_000, 50));

        var store = await OverlapStoreAsync("derived+hot", first, second);

        var read = await ReadOverlapAsync(store, batched);

        Assert.True(read.RepeatedKeys >= 3);
        Assert.Equal(read.FullDedupeRaw, read.FullDedupeReduced);
        Assert.Equal(read.FullDedupeRaw, read.OverlapRaw);
        Assert.Equal(read.FullDedupeRaw, read.OverlapReduced);
        foreach (var q in new long[] { 24, 25, 26 }) Assert.Contains(read.OverlapReduced, r => r.Row.Candidate.QueryId == q);
    }

    /// <summary>The pass is the same read as the full aggregate for windows that end in the past: rows collected after the scan end are not held.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARead_AsOfAPastInstant_ReadsTheFullDedupesRows(bool batched)
    {
        var (first, second) = ReopenedQueries(withBase: true);
        var store = await OverlapStoreAsync("derived+hot", first, second);

        var read = await ReadOverlapAsync(store, batched, Now.AddHours(-4), Now.AddHours(-1).AddMinutes(-40));

        Assert.Equal(read.FullDedupeRaw, read.FullDedupeReduced);
        Assert.Equal(read.FullDedupeRaw, read.OverlapRaw);
        Assert.Equal(read.FullDedupeRaw, read.OverlapReduced);
        Assert.NotEmpty(read.OverlapReduced);
    }
}
