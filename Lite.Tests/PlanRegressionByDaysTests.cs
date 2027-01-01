using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// #11484: a compare's read by day of first_execution_time returns, for each window, the rows the keyed read returns, from a store whose old rows are
    /// in two archive files with their derived files and whose newer rows are in the hot table. The store holds each case a dedupe or a day sum can get
    /// wrong, each on a query the read returns: an interval split across two archive files, an interval in the hot table and an archive file, an interval
    /// with a row collected after the earlier window's end (the windows see different newest rows), no first_execution_time, no query_hash, one plan_id
    /// with two plan hashes, and a replica role.
    /// </summary>
    [Fact]
    public async Task TheReadByDay_ReturnsTheRowsTheKeyedReadReturns_ForBothWindows()
    {
        var store = await NewStoreAsync();
        var cheapLast = Old.AddHours(3);
        /* The older row of an interval costs 20,000 a run and the newer row more, so a read that takes the older row returns another plan cost. */
        Row Cheap(long q, DateTime collected, long execs, DateTime lastExec, long cpu = 20_000) => new(_nextId++, collected, execs, q, q * 10 + 1, "0xCHEAP" + q, cpu, 3, lastExec);

        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));

        /* An interval split across two archive files: its older row is in the first file, its newest in the second. */
        rows.AddRange(Query(6));
        rows.Add(Cheap(6, cheapLast.AddMinutes(1), 30, cheapLast));

        /* An interval in the hot table and an archive file: the newest row is the hot one. */
        rows.AddRange(Query(7));
        rows.Add(Cheap(7, cheapLast.AddMinutes(1), 30, cheapLast));

        /* A row collected after the earlier window's end: the earlier window's newest row of the interval is the first, the later window's the second. */
        rows.AddRange(Query(8));
        rows.Add(Snapshot(8, 13, Now.AddHours(-3), Now.AddHours(-3), 150_000, 40));
        rows.Add(Snapshot(8, 13, Now.AddHours(-1), Now.AddHours(-1), 600_000, 90));

        /* An interval with no first_execution_time, its older row archived and its newest hot. */
        rows.AddRange(Query(9));
        rows.Add(Cheap(9, cheapLast.AddMinutes(1), 30, cheapLast) with { NullFirst = true });

        /* A query with no query_hash. */
        rows.AddRange(Query(10).Select(r => r with { NullQueryHash = true }));

        /* One plan_id with two plan hashes, the later hash on the costly plan the read returns. */
        rows.AddRange(Query(11));
        rows.Add(new Row(_nextId++, Recent.AddMinutes(31), 60, 11, 112, "0xCOSTLY11B", 500_000, 14, Recent.AddMinutes(30)));

        /* A replica role: the same query and plan on a primary and a secondary. */
        rows.AddRange(Query(12, "Db2", role: "SECONDARY"));
        rows.AddRange(Query(12, "Db2", costly: 330_000, role: "PRIMARY"));

        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");

        Publish(store, [Cheap(6, cheapLast.AddMinutes(2), 70, cheapLast, 90_000)]);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        Publish(store, [Cheap(7, Now.AddHours(-5), 80, cheapLast.AddMinutes(30), 70_000), Cheap(9, Now.AddHours(-5), 90, cheapLast.AddMinutes(30), 50_000) with { NullFirst = true }]);
        await RefreshAsync(store);
        await ReconcileAsync(store);

        /* The read builds no file of a day the hot table holds rows of (#9994): these tests pin the files the pass built, and the tests of the hot day files build them. */
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHotDayFilesOffForTests = true };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);

        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
        Assert.All(new long[] { 6, 7, 8, 9, 10, 11, 12 }, q => Assert.Contains(q, returned));
    }

    /// <summary>Reads the pair by day and by key, asserts each window's rows are equal, and returns the queries the windows returned and the derived files the read by day opened (from <paramref name="tally"/>).</summary>
    private static async Task<(HashSet<long> Queries, int FilesOpened)> AssertTheDaysReadEqualsTheKeyedReadAsync(
        DuckDbInitializer store, DuckDbFactCollector byDays, DuckDbFactCollector keyed, QueryStoreReducedSource.ReadTally? tally = null)
    {
        var token = TestContext.Current.CancellationToken;
        Assert.True(await byDays.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));
        var opened = tally?.DerivedFilesRead ?? 0;
        Assert.True(await keyed.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));

        var queries = new HashSet<long>();
        foreach (var context in new[] { Context(Now.AddHours(-2)), Context(Now) })
        {
            var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromDays, daysTime) = await byDays.ReadPlanRegressionCostAsync(context, plan);
            var (fromKeyed, keyedTime) = await keyed.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(daysTime.FromKeep);
            Assert.True(keyedTime.FromKeep);
            foreach (var row in fromKeyed) queries.Add(row.QueryId);
            var onlyKeyed = fromKeyed.Except(fromDays).Select(r => $"keyed q{r.QueryId} latest {r.LatestCpu} best {r.BestCpu} factor {r.RegressionFactor} db {r.DatabaseName}");
            var onlyDays = fromDays.Except(fromKeyed).Select(r => $"days q{r.QueryId} latest {r.LatestCpu} best {r.BestCpu} factor {r.RegressionFactor} db {r.DatabaseName}");
            Assert.True(fromKeyed.SequenceEqual(fromDays), $"window ending {context.TimeRangeEnd:HH:mm}: {string.Join(" | ", onlyKeyed.Concat(onlyDays))}");
            Assert.Equal(fromKeyed, fromDays);
        }

        return (queries, opened);
    }

    /// <summary>
    /// A store whose archive holds one day of first_execution_time in each of three files (days 9, 8 and 7 back) and whose hot table holds a fourth, so a
    /// hold made of one day or one hour has a file it needs and files it does not.
    /// </summary>
    private async Task<DuckDbInitializer> StoreWithADayInEachFileAsync()
    {
        var store = await NewStoreAsync();
        var queries = new List<Row>();
        queries.AddRange(Query(1));
        queries.AddRange(Query(2, costly: 300_000));
        queries.AddRange(Query(3, "Db2", 250_000));
        var hot = queries.Where(r => r.Interval > 10).Select(r => r with { First = Now.AddDays(-6) }).ToList();
        var days = new[] { (Interval: 1L, Back: 9, Name: "20260101"), (Interval: 2L, Back: 8, Name: "20260102") };
        var first = true;
        foreach (var (interval, back, name) in days)
        {
            var batch = queries.Where(r => r.Interval == interval).Select(r => r with { First = Now.AddDays(-back) }).ToList();
            if (first) batch.AddRange(hot);
            first = false;
            Publish(store, batch);
            await RefreshAsync(store);
            await ArchiveBeforeAsync(store, Now.AddDays(-1), name + "_000000_query_store_stats.parquet");
        }

        var third = queries.Where(r => r.Interval == 1).Select(r => r with { Id = _nextId++, Interval = 3, First = Now.AddDays(-7), CollectionTime = r.CollectionTime.AddHours(2), LastExecution = r.LastExecution.AddHours(2) }).ToList();
        Publish(store, third);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260103_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        return store;
    }

    /// <summary>#11484: a hold opens only the derived files that hold its days, and the read still returns the rows the keyed read returns.</summary>
    [Fact]
    public async Task AHold_OpensOnlyTheDerivedFilesThatHoldItsDays()
    {
        var store = await StoreWithADayInEachFileAsync();
        /* The hold's own files are the question here: the day files would take the closed days out of the holds. */
        var dayFolder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        if (Directory.Exists(dayFolder)) Directory.Delete(dayFolder, recursive: true);
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHoldTargetForTests = TimeSpan.FromMilliseconds(1) };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, opened) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed, QueryStoreReducedSource.TallyForTests());
        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
        Assert.True(byDays.PlanRegressionDayHoldsForTests >= 6, "the read did not split into a hold for each day");
        /* Four days, three files, each file holding one day: a hold opens the one file of its day, and the hold of the hot day opens none. A hold that
           opened every file would read 12. */
        Assert.Equal(3, opened);
    }

    /// <summary>
    /// #11484, #11246: with every closed day in a day file, a compare of two windows and a read of one window return the rows the keyed read returns,
    /// take days from files, take at most three holds and never run the keyed read.
    /// </summary>
    [Fact]
    public async Task TheReadByDay_TakesClosedDaysFromTheDayFiles_AndReturnsTheKeyedRows()
    {
        var store = await StoreWithADayInEachFileAsync();
        Assert.True(Directory.Exists(QueryStoreDayFiles.FolderFor(store.ArchivePath!)), "the store made no day files");
        /* Query 4 regressed and stopped running three days ago, so neither read may return it (#14459). */
        Publish(store, Query(4, costly: 400_000, latest: Now.AddDays(-3)));
        await RefreshAsync(store);
        /* The read builds no file of a day the hot table holds rows of (#9994): these tests pin the files the pass built, and the tests of the hot day files build them. */
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHotDayFilesOffForTests = true };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);
        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
        Assert.DoesNotContain(4L, returned);
        Assert.True(byDays.PlanRegressionDaysForTests.FromFiles >= 1, $"no day was taken from a file {byDays.PlanRegressionDaysForTests}");
        Assert.True(byDays.PlanRegressionDayHoldsForTests <= 3, $"{byDays.PlanRegressionDayHoldsForTests} holds");
        Assert.Equal(0, byDays.KeyPassReadsForTests);

        /* The one-window read goes by day as well. */
        var oneWindow = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var oneKeyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var context = Context(Now);
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), TestContext.Current.CancellationToken);
        var (fromDays, _) = await oneWindow.ReadPlanRegressionCostAsync(context, plan);
        var (fromKeyed, _) = await oneKeyed.ReadPlanRegressionCostAsync(context, plan);
        Assert.NotEmpty(fromKeyed);
        Assert.Equal(fromKeyed, fromDays);
        Assert.True(oneWindow.PlanRegressionDaysForTests.FromFiles >= 1, $"the one-window read took no day from a file {oneWindow.PlanRegressionDaysForTests}");
        Assert.True(oneWindow.PlanRegressionDayHoldsForTests <= 3, $"{oneWindow.PlanRegressionDayHoldsForTests} holds");
    }

    /// <summary>#11484: a reset between two holds ends the read by day, and the keyed read answers the full result.</summary>
    [Fact]
    public async Task AResetBetweenTwoHolds_StillGivesTheFullAnswer()
    {
        var store = await StoreWithADayInEachFileAsync();
        var holdsSeen = 0;
        var byDays = new DuckDbFactCollector(store)
        {
            CostKeep = new PlanRegressionCostKeep(),
            PlanRegressionHoldTargetForTests = TimeSpan.FromMilliseconds(1),
            BucketCompareBetweenHoldsForTests = (hold, _) =>
            {
                holdsSeen = hold;

                /* A reset bumps the store's generation: the stop and the resume are what it does to the store. */
                if (hold == 3)
                {
                    DuckDbFactCollector.PlanRegressionStore.Stop(store);
                    DuckDbFactCollector.PlanRegressionStore.Resume(store);
                }

                return Task.CompletedTask;
            },
        };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);

        Assert.True(holdsSeen >= 3, "the read ended before its second hold, so no reset came between two holds");
        Assert.Equal(0, byDays.PlanRegressionDayHoldsForTests);
        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
    }

    /// <summary>
    /// #11484: a day priced past the ceiling is split by hour, no hold is priced past the ceiling, an hour past it is a hold of its own, and the hold
    /// after one that ran slower than its price is smaller.
    /// </summary>
    [Fact]
    public void ADayPricedPastTheCeiling_SplitsByHour_AndNoHoldIsPricedPastTheCeiling_AndAnHourPastItRunsAlone()
    {
        var day = new DateTime(2026, 3, 1);
        var hours = Enumerable.Range(0, 24).ToDictionary(h => day.AddHours(h), _ => 100L);
        var target = TimeSpan.FromMilliseconds(167);
        const double fixedMicros = 250_000;
        const double rowMicros = 1.25;

        List<DuckDbFactCollector.PlanRegressionDayHold> HoldsOf(Dictionary<DateTime, long> rowsOf)
        {
            var sorted = rowsOf.OrderBy(h => h.Key).ToList();
            var holds = new List<DuckDbFactCollector.PlanRegressionDayHold>();
            var next = 0;
            DateTime? from = null;
            while (true)
            {
                var hold = DuckDbFactCollector.NextDayHold(sorted, next, from, fixedMicros, rowMicros, target, out next);
                holds.Add(hold);
                if (hold.To is not { } to) break;
                from = to;
            }

            Assert.Equal(sorted.Count, next);
            return holds;
        }

        var holds = HoldsOf(hours);
        Assert.True(holds.Count > 1);
        var ceiling = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(target);
        Assert.All(holds, h => Assert.True(fixedMicros + h.Rows * rowMicros <= ceiling.TotalMicroseconds));
        Assert.Equal(2400, holds.Sum(h => h.Rows));
        Assert.Null(holds[0].From);
        Assert.Null(holds[^1].To);
        for (var i = 1; i < holds.Count; i++) Assert.Equal(holds[i - 1].To, holds[i].From);

        hours[day] = 1_000_000;
        var alone = HoldsOf(hours);
        Assert.Contains(alone, h => h.Rows == 1_000_000);
        Assert.Equal(2300 + 1_000_000, alone.Sum(h => h.Rows));

        /* A hold that ran at twice its price: the next hold is smaller than the first was. */
        var days = Enumerable.Range(0, 8).SelectMany(d => Enumerable.Range(0, 24).Select(h => new KeyValuePair<DateTime, long>(day.AddDays(d).AddHours(h), 12_000L))).ToList();
        var wide = TimeSpan.FromMilliseconds(1300);
        var firstHold = DuckDbFactCollector.NextDayHold(days, 0, null, fixedMicros, rowMicros, wide, out var after);
        var slower = DuckDbFactCollector.MeasuredRowMicros(rowMicros, rowMicros, TimeSpan.FromMicroseconds(fixedMicros + firstHold.Rows * rowMicros * 2), firstHold.Rows, fixedMicros);
        Assert.Equal(rowMicros * 2, slower, 6);
        var secondHold = DuckDbFactCollector.NextDayHold(days, after, firstHold.To, fixedMicros, slower, wide, out _);
        Assert.True(secondHold.Rows < firstHold.Rows, "the hold after a slow hold is not smaller");

        /* A hold that ran inside its price takes the price back to the fixed row price, and no lower. */
        Assert.Equal(rowMicros, DuckDbFactCollector.MeasuredRowMicros(rowMicros, rowMicros * 2, TimeSpan.FromMicroseconds(fixedMicros), firstHold.Rows, fixedMicros));
    }

    private const int OtherServerId = ServerId + 1;

    /// <summary>
    /// A store with the cases a day sum can get wrong, in two archive files with a closed day in each (9 and 8 back) and the hot table on day 6: no
    /// query_hash, one plan_id with two plan hashes, a replica role under a replica scope, no first_execution_time, a second server, and an interval
    /// (query 1, collected 3 and 1 hours back) that day 8 holds in a third file, cut by the first window's end.
    /// </summary>
    private async Task<DuckDbInitializer> StoreForDayCasesAsync()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(20).Select(r => r with { NullQueryHash = true }));
        rows.AddRange(Query(21));
        rows.Add(new Row(_nextId++, Recent.AddMinutes(31), 60, 21, 212, "0xCOSTLY21B", 500_000, 13, Recent.AddMinutes(30)));
        rows.AddRange(Query(22, "Db2", role: "SECONDARY"));
        rows.AddRange(Query(22, "Db2", costly: 330_000, role: "PRIMARY"));
        rows.AddRange(Query(23).Select(r => r with { NullFirst = true }));

        /* Query 40 regresses inside the first window: its cheap plan (days 9 and 8 back) and its costly plan (3 hours back, on day 6) were both collected
           before the first window's end, over the execution and CPU floors. A third costly interval, collected after that end, is in the second window
           alone, so the two windows return different figures for it. */
        rows.AddRange(Query(40, latest: Now.AddHours(-3)));
        rows.Add(new Row(_nextId++, Recent, 80, 40, 402, "0xCOSTLY40", 400_000, 33, Recent));
        List<Row> Place(IEnumerable<Row> source) => source.Select(r => r.NullFirst ? r : r with { First = Now.AddDays(r.Interval switch { 1 => -9, 2 => -8, _ => -6 }) }).ToList();
        var placed = Place(rows);
        Publish(store, placed.Where(r => r.Interval != 2));
        Publish(store, Place(Query(30)).Where(r => r.Interval != 2), OtherServerId);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        Publish(store, placed.Where(r => r.Interval == 2));
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");

        /* The two rows of one interval of query 1's costly plan: the earlier is inside the first window, the newer after its end. */
        Publish(store,
        [
            new Row(_nextId++, Now.AddHours(-3), 40, 1, 12, "0xCOSTLY1", 150_000, 14, Now.AddHours(-3), First: Now.AddDays(-8)),
            new Row(_nextId++, Now.AddHours(-1), 90, 1, 12, "0xCOSTLY1", 600_000, 14, Now.AddHours(-1), First: Now.AddDays(-8)),
        ]);
        await RefreshAsync(store);
        ArchiveInterval(store, 14, "20260103_000000_query_store_stats.parquet");
        await store.CreateArchiveViewsAsync();
        await ReconcileAsync(store);
        Assert.True(QueryStoreDayFiles.CurrentDays(store.ArchivePath!).Count >= 2, "the store made no day files");
        return store;
    }

    /// <summary>A late row of query 1's costly plan, on day 9 back, collected after the first window's end and inside the second's.</summary>
    private Row LateRowOfDayNine() => new(_nextId++, Recent.AddMinutes(6), 500, 1, 12, "0xCOSTLY1", 900_000, 50, Recent.AddMinutes(5), First: Now.AddDays(-9));

    /// <summary>What the archive pass does with an interval's hot rows, as one step: they go to a new archive file, and leave the hot table and the newest tables.</summary>
    private static void ArchiveInterval(DuckDbInitializer store, long interval, string name)
    {
        var path = Path.Combine(store.ArchivePath!, name).Replace("\\", "/");
        Execute(store,
            $"COPY (SELECT * FROM {Table} WHERE runtime_stats_interval_id = {interval}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
            $"DELETE FROM {Table} WHERE runtime_stats_interval_id = {interval}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE runtime_stats_interval_id = {interval}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE runtime_stats_interval_id = {interval}");
        store.BumpArchiveViewGeneration();
    }

    /// <summary>
    /// Reads one window or two by day and by key, asserts each window's rows are equal, and returns the days the read by day took from files and read
    /// as intervals, and the rows of the second window.
    /// </summary>
    private static async Task<(int FromFiles, int AsIntervals, object Rows)> ReadByDaysAndByKeyAsync(
        DuckDbInitializer store, bool twoWindows, Action<DuckDbFactCollector>? configure = null, List<List<DuckDbFactCollector.PlanRegressionCandidate>>? perWindow = null,
        bool hotFilesOff = true)
    {
        var token = TestContext.Current.CancellationToken;
        /* The read builds no file of a day the hot table holds rows of (#9994): these tests pin the files the pass built, and the tests of the hot day files build them. */
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHotDayFilesOffForTests = hotFilesOff };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        configure?.Invoke(byDays);
        var counts = (FromFiles: 0, AsIntervals: 0);
        if (twoWindows)
        {
            Assert.True(await byDays.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));
            Assert.True(byDays.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer the pair");
            counts = byDays.PlanRegressionDaysForTests;
            Assert.True(await keyed.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));
        }

        object rows = new();
        var windowRows = new List<object>();
        foreach (var context in twoWindows ? new[] { Context(Now.AddHours(-2)), Context(Now) } : new[] { Context(Now) })
        {
            var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromDays, _) = await byDays.ReadPlanRegressionCostAsync(context, plan);
            if (!twoWindows)
            {
                Assert.True(byDays.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer");
                counts = byDays.PlanRegressionDaysForTests;
            }

            var (fromKeyed, _) = await keyed.ReadPlanRegressionCostAsync(context, plan);
            /* Both windows hold a regression (query 40 is in both, with different figures), so a wrong first window cannot pass as two empty lists. */
            Assert.NotEmpty(fromKeyed);
            Assert.Equal(fromKeyed, fromDays);
            if (twoWindows) windowRows.Add(fromKeyed);
            perWindow?.Add(fromKeyed);
            rows = fromKeyed;
        }

        if (twoWindows) Assert.NotEqual(windowRows[0], windowRows[1]);
        return (counts.FromFiles, counts.AsIntervals, rows);
    }

    /// <summary>
    /// #11484: with every closed day in a day file, with some, and with none, and with a late hot row on a day that has a file, a read of two windows
    /// and of one returns the keyed read's rows, and the days it takes from files are the days that have a current file and no hot row.
    /// </summary>
    [Theory]
    [InlineData("all", true, false)]
    [InlineData("all", false, false)]
    [InlineData("all", true, true)]
    [InlineData("all", false, true)]
    [InlineData("some", true, false)]
    [InlineData("some", false, false)]
    [InlineData("some", true, true)]
    [InlineData("some", false, true)]
    [InlineData("none", true, false)]
    [InlineData("none", false, false)]
    [InlineData("none", true, true)]
    [InlineData("none", false, true)]
    public async Task TheReadByDay_ReturnsTheKeyedRows_WhichDaysHaveFilesOrALateHotRow(string files, bool twoWindows, bool lateHotRow)
    {
        var store = await StoreForDayCasesAsync();
        var (all, _, withoutLate) = await ReadByDaysAndByKeyAsync(store, twoWindows);
        Assert.True(all >= 2, $"the store has {all} days from files, so a case with fewer proves nothing");

        if (lateHotRow)
        {
            Publish(store, [LateRowOfDayNine()]);
            await RefreshAsync(store);
            await store.CreateArchiveViewsAsync();
        }

        if (files == "none") Directory.Delete(QueryStoreDayFiles.FolderFor(store.ArchivePath!), recursive: true);
        else if (files == "some") File.Delete(QueryStoreDayFiles.CurrentDays(store.ArchivePath!)[0].Path);

        var (fromFiles, asIntervals, rows) = await ReadByDaysAndByKeyAsync(store, twoWindows);
        var expected = files == "none" ? 0 : all - (files == "some" ? 1 : 0) - (lateHotRow ? 1 : 0);
        Assert.Equal(expected, fromFiles);
        Assert.True(asIntervals > 0, "no day was read as intervals");
        if (lateHotRow) Assert.NotEqual(withoutLate, rows);
    }

    /// <summary>
    /// #11484: a day collected in part after the first window's end is read as intervals for that window and from its file for the other, so the two
    /// windows return the keyed read's rows and the pair reads one day more as intervals than one window does.
    /// </summary>
    [Fact]
    public async Task ADayCollectedInPartAfterTheFirstWindowsEnd_IsReadAsIntervalsForThatWindowAndFromItsFileForTheOther()
    {
        var store = await StoreForDayCasesAsync();
        var (pairFiles, pairIntervals, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: true);
        var (oneFiles, oneIntervals, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);

        Assert.Equal(oneFiles, pairFiles);
        Assert.Equal(oneIntervals + 1, pairIntervals);
    }

    /// <summary>
    /// #11484: the day that holds the second window's scan start is closed for the first window (every row passes it) and cut for the second (a row
    /// ends before that start), so the pair takes it from its file for the first window and reads it as intervals for the second. The first window
    /// leaves the day out of its interval read, or it counts the day twice. The day's cheap plan runs 20 times in the first window (a
    /// plan under 25 runs is no plan), so a double count of 40 makes it the best plan, and the first window's best cost is no longer the keyed read's.
    /// </summary>
    [Fact]
    public async Task ADayClosedForTheFirstWindowAndCutByTheSecond_IsCountedOnceForTheFirstWindow()
    {
        var store = await StoreForDayCasesAsync();
        var (filesBefore, intervalsBefore, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: true);

        /* Query 60's day (15 back) holds three intervals, all collected before the first window ends. The scan starts are Now less 14 days and 4 hours
           (second window) and 2 hours earlier (first window): the first interval's last execution is between them, the other two are after both. */
        var first = Now.AddDays(-15);
        var beforeSecondStart = Now.AddDays(-14).AddHours(-5);
        var afterSecondStart = Now.AddDays(-14).AddHours(-3);
        Publish(store,
        [
            new Row(_nextId++, beforeSecondStart.AddMinutes(1), 10, 60, 601, "0xDAYCHEAP60", 8_000, 70, beforeSecondStart, First: first),
            new Row(_nextId++, afterSecondStart.AddMinutes(1), 10, 60, 601, "0xDAYCHEAP60", 8_000, 71, afterSecondStart, First: first),
            new Row(_nextId++, afterSecondStart.AddMinutes(1), 30, 60, 602, "0xDAYMID60", 20_000, 72, afterSecondStart, First: first),
            /* The costly plan, in the hot table on the day the hot rows are on, collected before the first window ends. */
            new Row(_nextId++, Now.AddHours(-3).AddMinutes(1), 80, 60, 603, "0xCOSTLY60", 200_000, 80, Now.AddHours(-3), First: Now.AddDays(-6)),
        ]);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260104_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.Contains(QueryStoreDayFiles.CurrentDays(store.ArchivePath!), d => d.Day == DateOnly.FromDateTime(first));

        var windows = new List<List<DuckDbFactCollector.PlanRegressionCandidate>>();
        var (filesAfter, intervalsAfter, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: true, perWindow: windows);

        /* Both windows return query 60, with the day's mid plan as the best plan, never its cheap plan. */
        Assert.Equal(2, windows.Count);
        Assert.All(windows, rows => Assert.Equal(20_000, Assert.Single(rows, c => c.QueryId == 60).BestCpu));
        /* The day is served from its file for the first window and read as intervals for the second: it is in both counts. */
        Assert.Equal(filesBefore + 1, filesAfter);
        Assert.Equal(intervalsBefore + 1, intervalsAfter);
    }

    /// <summary>#11484: a day file the sweep deleted after the read listed it is read as intervals, and the answer is the keyed read's.</summary>
    [Fact]
    public async Task ADayFileDeletedAfterTheListing_GivesTheFullAnswer()
    {
        var store = await StoreForDayCasesAsync();
        var (all, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);
        var deleted = false;

        var (fromFiles, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false, byDays => byDays.AfterDayFilesListedForTests = listed =>
        {
            if (deleted) return;
            deleted = true;
            File.Delete(listed[0].Path);
        });

        Assert.True(deleted);
        Assert.Equal(all - 1, fromFiles);
    }

    /// <summary>
    /// #11484: the archive pass moves a day's last hot rows into a new archive file between the read's listing of the day files and its check of the
    /// hot table. The day's old file, listed before the pass, lacks those rows, and the hot check finds none, so a read that kept the listing took
    /// the old file and returned the wrong rows. The files are listed again under the hold, and the day is read as intervals.
    /// </summary>
    [Fact]
    public async Task AnArchivePassBetweenTheListingAndTheHotCheck_GivesTheFullAnswer()
    {
        var store = await StoreForDayCasesAsync();
        var (all, _, withoutLate) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);
        Publish(store, [LateRowOfDayNine()]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        var passed = false;

        var (fromFiles, _, rows) = await ReadByDaysAndByKeyAsync(store, twoWindows: false, byDays => byDays.AfterDayFilesListedForTests = _ =>
        {
            if (passed) return;
            passed = true;
            ArchiveInterval(store, 50, "20260104_000000_query_store_stats.parquet");
            store.CreateArchiveViewsAsync().GetAwaiter().GetResult();
        });

        Assert.True(passed);
        Assert.NotEqual(withoutLate, rows);
        Assert.True(fromFiles < all, "the day the pass moved rows of was still taken from its old file");
    }

    /// <summary>
    /// #9994: the listing now comes after the hold that reads the hot rows' fingerprints, and the hot day files are on. A day listed under its
    /// fingerprint (its file holds its hot rows) keeps its answer when an archive pass moves those hot rows into an archive file before the day
    /// is read: the file has every row of the day, so the read returns the keyed read's rows, and the late row is in them.
    /// </summary>
    [Fact]
    public async Task AnArchivePassAfterADayWasListedUnderItsFingerprint_StillGivesTheKeyedReadsAnswer()
    {
        var store = await StoreForDayCasesAsync();
        var (_, _, withoutLate) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);
        Publish(store, [LateRowOfDayNine()]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        Assert.True(await BuildHotDayFilesAsync(store) >= 2);
        var dayNine = DateOnly.FromDateTime(Now.AddDays(-9));
        Assert.Contains(dayNine, QueryStoreDayFiles.CurrentDays(store.ArchivePath!, HotFingerprints(store)).Select(d => d.Day));
        var passed = false;

        var (fromFiles, _, rows) = await ReadByDaysAndByKeyAsync(store, twoWindows: false, byDays => byDays.AfterDayFilesListedForTests = listed =>
        {
            if (passed) return;
            passed = true;
            Assert.Contains(dayNine, listed.Select(l => l.Day));
            ArchiveInterval(store, 50, "20260104_000000_query_store_stats.parquet");
            store.CreateArchiveViewsAsync().GetAwaiter().GetResult();
        }, hotFilesOff: false);

        Assert.True(passed);
        Assert.NotEqual(withoutLate, rows);
        Assert.True(fromFiles >= 1, "no day was taken from a file");
    }

    /// <summary>
    /// #11408, #11484: a query whose statement hash moves between a day the read takes from its file (day 8 back, hash 0xMOVED) and a day it reads as
    /// intervals (the hot table, day 6 back, hash 0xH) is one query, with the keyed read's figures. The hash pick is taken over all of a plan key's
    /// rows after the days are merged, never inside one day: a pick inside a day would rank the 0xH rows alone, without the interval of the file day.
    /// </summary>
    [Fact]
    public async Task AQueryWhoseHashMovesBetweenAFileDayAndAnIntervalDay_IsOneQueryWithTheKeyedReadsFigures()
    {
        var store = await NewStoreAsync();
        var rows = Query(41).Select(r => r with { First = Now.AddDays(r.Interval < 10 ? -9 : -6) }).ToList();
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");

        /* The costly plan's third interval, in an archive file of its own on day 8 back, under a statement hash the hot rows do not carry. */
        Publish(store, [new Row(_nextId++, Now.AddHours(-3), 90, 41, 412, "0xCOSTLY41", 200_000, 13, Now.AddHours(-3), First: Now.AddDays(-8), QueryHash: "0xMOVED")]);
        await RefreshAsync(store);
        ArchiveInterval(store, 13, "20260102_000000_query_store_stats.parquet");
        await store.CreateArchiveViewsAsync();
        await ReconcileAsync(store);

        var (fromFiles, asIntervals, result) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);

        Assert.True(fromFiles >= 2, "the file days were not taken from their files");
        Assert.True(asIntervals > 0, "the hot day was not read as intervals");
        var candidates = Assert.IsType<List<DuckDbFactCollector.PlanRegressionCandidate>>(result);
        Assert.Single(candidates, c => c.QueryId == 41);
    }
}
