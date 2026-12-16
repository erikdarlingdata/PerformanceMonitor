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

        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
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
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);
        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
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

                /* A reset bumps the store's generation: the stop and the resume are what it does to the kept buckets. */
                if (hold == 3)
                {
                    DuckDbFactCollector.BucketCache.StopForClose(store, TimeSpan.FromSeconds(5));
                    DuckDbFactCollector.BucketCache.Resume(store);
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
}
