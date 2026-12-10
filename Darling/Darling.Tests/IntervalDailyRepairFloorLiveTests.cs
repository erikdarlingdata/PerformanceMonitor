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

/// <summary>
/// #10684, end to end on a scratch store: the Query Store interval hourly keeps 7 days and the interval daily built from it keeps 12,
/// so the days between exist only in the interval daily. A forced refresh over a range whose source holds no row deletes what the
/// aggregate holds there, so a forced repair (the backfill commands and the hole repair run one) must not start below the first day
/// the source holds whole. The day-grain daily reads the interval daily and has no retention, so the same holds for it. Each test
/// seeds eleven days, refreshes the whole chain, then drops the source's old days the way retention does, and compares the rows of
/// every day (count plus a hash of the row text) before and after the repair.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here goes through
   ScratchPostgres.CreateAsync, which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then
   works entirely inside it. It never touches the shared database's tables, so it cannot race the live
   collection, and serializing it would be pure slowdown. Leave it out; this comment is here so the next sweep
   does not "fix" it. */
public sealed class IntervalDailyRepairFloorLiveTests
{
    private const int ServerId = -1068401;
    private const string ServerName = "interval-daily-floor";
    private const int Days = 11;

    /// <summary>Fixed anchor day (never wall clock), so the tests pass at any hour.</summary>
    private static readonly DateTime D0 = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly string Hourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;
    private static readonly string Parent = TimescaleSupport.QueryStoreStatsIntervalDailyView;
    private static readonly string Child = TimescaleSupport.QueryStoreStatsDayGrainDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;

    /// <summary>What <see cref="ChangeRawRowAsync"/> adds to one raw row's execution count.</summary>
    private const long ChangedBy = 4987;

    /// <summary>The scratch database's connection string, for a test that needs a second session.</summary>
    private static readonly System.Threading.AsyncLocal<string?> ScratchConnectionString = new();

    /// <summary>The clock a repair runs as of when the test needs it to run: its retention cutoff (7 days less the one-day margin for the
    /// interval hourly, 12 for the interval daily) falls before every source chunk left in the store, so no chunk counts as droppable
    /// (#10720 item 6). Without it the wall clock is months past the fixed anchor day, every chunk is droppable, and the floor skips the repair.</summary>
    private static readonly DateTime RetentionClock = D0.AddDays(5);

    /// <summary>The source's oldest day starts at midnight: the hourly holds days D0+5 on, the interval daily also holds D0 to D0+4.</summary>
    private static readonly DateTime WholeEdge = D0.AddDays(5);

    /// <summary>The source's oldest day starts mid-day: the hourly holds D0+5 from 10:00 on, the interval daily holds D0+5 whole.</summary>
    private static readonly DateTime PartialEdge = D0.AddDays(5).AddHours(10);

    /// <summary>(a) A forced repair of one day the interval hourly no longer holds leaves that day as it was, and so does a repair over
    /// the whole range, the way the backfill command runs it.</summary>
    [Fact]
    public async Task ForcedRepair_OverDaysTheHourlyNoLongerHolds_LeavesTheIntervalDailyAsItWas()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            Assert.Equal(Days, before.Count);

            await RollupBackfill.RepairResultAtAsync(connection, Parent, D0.AddDays(2), D0.AddDays(3), Silent(), RetentionClock, ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over one day the hourly no longer holds");

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped, "a repair over the whole range runs");
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the whole range");
        });
    }

    /// <summary>(b) The hourly's oldest day starts mid-day and the interval daily holds that day whole: a forced repair over it keeps it.</summary>
    [Fact]
    public async Task ForcedRepair_OverAPartialHourlyDay_KeepsTheWholeDayTheIntervalDailyHolds()
    {
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);

            await RollupBackfill.RepairResultAtAsync(connection, Parent, D0.AddDays(5), D0.AddDays(6), Silent(), RetentionClock, ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the partial day");

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped, "a repair over the whole range runs");
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the whole range");
        });
    }

    /// <summary>The floor skips a partial day only when the interval daily holds a row for it: a day it holds none for is still built from
    /// the hours the source has, so the aggregate does not stay short of its source.</summary>
    [Fact]
    public async Task ForcedRepair_OverAPartialHourlyDay_BuildsADayTheIntervalDailyHoldsNoRowFor()
    {
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            Assert.False(before.ContainsKey(D0.AddDays(5)));

            /* As of the anchor, not the wall clock: this store's source chunks sit months behind the wall clock, so every one would
               count as droppable by retention (#10720 item 6), and the repair over a range the interval daily holds rows in would be skipped. */
            await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), D0.AddDays(5), ct);

            var after = await SnapshotAsync(connection, Parent, ct);
            var rebuilt = after.Where(day => day.Key != D0.AddDays(5)).ToDictionary(day => day.Key, day => day.Value);
            AssertSame(before, rebuilt, "a repair that builds the day the aggregate lacked");
            Assert.Equal(28L, after[D0.AddDays(5)].Rows);   // hours 10 to 23, two queries an hour
        }, parentWithoutDay: D0.AddDays(5));
    }

    /// <summary>A source that holds no row at all runs no refresh over the days the interval daily holds.</summary>
    [Fact]
    public async Task ForcedRepair_WhenTheHourlyHoldsNoRow_LeavesTheIntervalDailyAndTheDayGrainDaily()
    {
        await RunAsync(D0.AddDays(Days), async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, before.Count);

            /* No Skipped assert: a source with no row leaves nothing to refresh, so the repair is reported as skipped by design. */
            await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair with an empty source");
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily");
        });
    }

    /// <summary>(d) After a repair of the interval daily, a forced refresh of the day-grain daily over the same days keeps them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_AfterTheIntervalDailyRepair_KeepsEveryDay()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, childBefore.Count);

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped, "a repair over the whole range runs");
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped, "a repair over the whole range runs");
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily after both repairs");
        });
    }

    /// <summary>(d, retention) The interval daily's own retention drops its oldest days and the day-grain daily keeps them: a forced
    /// refresh of the day-grain daily over those days must not empty them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverDaysTheIntervalDailyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await DropChunksAsync(connection, Parent, D0.AddDays(2), ct);
            var oldest = await OldestAsync(connection, Parent, ct);
            Assert.True(oldest is DateTime held && held > D0 && held <= D0.AddDays(3), $"the interval daily's retention left its oldest row at {oldest:o}");

            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, childBefore.Count);

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped, "a repair over the whole range runs");
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily over days its source no longer holds");
        }, oneDayParentChunks: true);
    }

    /// <summary>
    /// #10720 item 6: the interval hourly's retention job (and the interval daily's, for the day-grain daily) can drop a source chunk under
    /// a forced repair that runs for hours. The source chunks of this store are months older than the wall clock, so each is one the
    /// retention can drop. A repair over days of such a chunk is skipped and leaves the rollup as it is. The day D0+7 is deleted from the
    /// rollup first, so a refresh that ran would put it back from the source, which still holds it. The two rollups share the one floor
    /// helper (<c>RaiseFloorPastDroppableSourceChunksAsync</c>), so each is run through it here.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ForcedRepair_OverDaysOfASourceChunkTheRetentionCanDrop_IsSkipped_AndLeavesTheRollupAsItIs(bool dayGrain)
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var view = dayGrain ? Child : Parent;
            var day = D0.AddDays(7);
            await using (var delete = new NpgsqlCommand($"DELETE FROM {await ResolveAsync(connection, view, ct)} WHERE bucket = $1", connection))
            {
                delete.Parameters.AddWithValue(day);
                Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0, "the day must be held before it is deleted");
            }

            var tampered = await SnapshotAsync(connection, view, ct);
            Assert.False(tampered.ContainsKey(day));

            var result = await RollupBackfill.RepairResultAsync(connection, view, D0.AddDays(5), D0.AddDays(10), Silent(), ct);

            Assert.True(result.Skipped, "a range of days in a chunk the retention can drop is left out by the floor");
            AssertSame(tampered, await SnapshotAsync(connection, view, ct), "a repair over days of a chunk the retention can drop");
        });
    }

    /// <summary>
    /// #10720 item 6: a source chunk counts as droppable when it will be eligible within a day, because a repair that runs for hours
    /// reaches its oldest days last and the retention job runs on its own schedule meanwhile. The clock is set so the hourly chunk that
    /// holds D0+7 becomes eligible 12 hours later, which the old one-hour margin did not cover. The repair over D0+6 to D0+9 then starts
    /// at that chunk's end, and the deleted day D0+7 stays deleted.
    /// </summary>
    [Fact]
    public async Task ForcedRepair_OverAChunkEligibleWithinADay_StartsPastIt()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var day = D0.AddDays(7);
            await using (var delete = new NpgsqlCommand($"DELETE FROM {await ResolveAsync(connection, Parent, ct)} WHERE bucket = $1", connection))
            {
                delete.Parameters.AddWithValue(day);
                Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0);
            }

            await using var chunk = new NpgsqlCommand($@"
SELECT c.range_end::timestamp FROM timescaledb_information.chunks AS c
WHERE to_regclass('{await ResolveAsync(connection, Hourly, ct)}') = format('%I.%I', c.hypertable_schema, c.hypertable_name)::regclass
AND c.range_start <= $1 AND c.range_end > $1 ORDER BY c.range_start LIMIT 1", connection);
            chunk.Parameters.AddWithValue(day);
            var chunkEnd = (DateTime)(await chunk.ExecuteScalarAsync(ct))!;
            Assert.True(chunkEnd > day, "the chunk must hold the day");

            var asOf = chunkEnd.AddDays(7).AddHours(-12);
            var result = await RollupBackfill.RepairResultAtAsync(connection, Parent, D0.AddDays(6), D0.AddDays(9), Silent(), asOf, ct);

            Assert.False((await SnapshotAsync(connection, Parent, ct)).ContainsKey(day), "the repair must not rebuild a day of a chunk about to be eligible");
            Assert.True(result.Skipped || result.RefreshedFrom >= chunkEnd, $"the repair started at {result.RefreshedFrom:O}, below the chunk's end {chunkEnd:O}");
        });
    }

    /// <summary>
    /// The two floors meet on the corrected hourly and the unmarked corrected daily (#10720 item 3 and item 6). Both read the interval
    /// hourly, whose chunks sit months behind the wall clock here, so each is one the retention can drop. The source's oldest day is the
    /// lower edge and the droppable chunk's end the higher one, and a repair over days the corrected view holds is skipped at the higher
    /// edge. A day deleted from the view first stays deleted, which a refresh that ran would have put back from the source.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ForcedRepair_OfTheCorrectedViews_OverDaysOfASourceChunkTheRetentionCanDrop_IsSkipped_AndLeavesThemAsTheyAre(bool daily)
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var view = daily ? CorrectedDaily : CorrectedHourly;
            var day = D0.AddDays(7);
            await using (var delete = new NpgsqlCommand($"DELETE FROM {await ResolveAsync(connection, view, ct)} WHERE bucket = $1", connection))
            {
                delete.Parameters.AddWithValue(day);
                Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0, "the bucket must be held before it is deleted");
            }

            var tampered = await SnapshotAsync(connection, view, ct);
            var result = await RollupBackfill.RepairResultAsync(connection, view, D0.AddDays(5), D0.AddDays(10), Silent(), ct);

            Assert.True(result.Skipped, "a range of days in a chunk the retention can drop is left out by the floor");
            AssertSame(tampered, await SnapshotAsync(connection, view, ct), "a repair of a corrected view over days of a chunk the retention can drop");
        });
    }

    /// <summary>#10720 item 2: with no interval daily row for the hourly's partial first day D, the interval daily repair builds D from the
    /// hours the hourly still holds. The day-grain daily already holds D whole, and a forced repair of it must not read the partial D as
    /// whole: the range is split around D and the other days are rebuilt as before.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverAPartialDayTheIntervalDailyBuilt_KeepsTheDayItHolds()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.True(childBefore.ContainsKey(day));
            Assert.False((await SnapshotAsync(connection, Parent, ct)).ContainsKey(day));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(28L, (await SnapshotAsync(connection, Parent, ct))[day].Rows);   // the partial day, hours 10 to 23

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), PartialDayNotice(day), RetentionClock, ct)).Skipped);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "a repair of the day-grain daily over the partial day");
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10692 item 3 and #10720 item 2 together: the day-grain daily's refresh skips the partial day D, and a refresh that skips
    /// everything it was asked for is reported as skipped, so the hole repair, the partial-daily heal and the daily-child repair do not count
    /// or chain it. A range inside D runs nothing and names D's next day as the floor. A range that starts in D and runs past it starts at
    /// the day after D, and the part of D below it is not claimed as refreshed.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverOnlyThePartialDay_IsReportedAsSkipped_AndARangePastItStartsAfterIt()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.True(childBefore.ContainsKey(day));

            var inside = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(1), PartialDayNotice(day), RetentionClock, ct);
            Assert.True(inside.Skipped, "a range wholly inside the partial day runs nothing");
            Assert.Equal(day.AddDays(1), inside.SkippedBelowFloor);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "a repair over only the partial day");

            var past = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(3), PartialDayNotice(day), RetentionClock, ct);
            Assert.False(past.Skipped);
            Assert.Equal(day.AddDays(1), past.RefreshedFrom);
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10720 item 4: the day-grain daily's refresh tells its disclosure that it left the partial day D alone, so a repair, the
    /// hole repair and the partial-daily heal that read the same disclosure do not report a refresh of D that never ran. A range that
    /// does not reach D says nothing.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverThePartialDay_TellsTheDisclosureItLeftTheDayAlone()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var notices = new List<string>();
            var disclosure = new RefreshDisclosure(notices.Add);

            var inside = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(1), disclosure, RetentionClock, ct);
            Assert.True(inside.Skipped);
            var skipNotice = Assert.Single(notices);
            Assert.Contains(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), skipNotice, StringComparison.Ordinal);
            Assert.Contains(Child, skipNotice, StringComparison.Ordinal);

            notices.Clear();
            var past = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(3), disclosure, RetentionClock, ct);
            Assert.False(past.Skipped);
            Assert.Single(notices);

            notices.Clear();
            var above = await RollupBackfill.RepairResultAtAsync(connection, Child, day.AddDays(1), day.AddDays(3), disclosure, RetentionClock, ct);
            Assert.False(above.Skipped);
            Assert.Empty(notices);
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10720 item 4, the review of #10754: the day-grain daily's refresh splits around the partial day D and refreshes the newer
    /// part first. A stop between the two parts then leaves the older part undone, which the coverage floor reads as short, and never the
    /// newer part undone behind a floor that reads as covered. The refresh writes each part in its own transactions, so every row of the
    /// newer part carries an earlier transaction id than every row of the older part, and D keeps its own row untouched.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_AroundThePartialDay_RefreshesTheNewerPartFirst()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            await PinMergeRefreshOffAsync(connection, ct);
            var partialBefore = (await XminByDayAsync(connection, Child, ct))[day];
            var result = await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), PartialDayNotice(day), RetentionClock, ct);
            Assert.False(result.Skipped);
            Assert.Equal(D0, result.RefreshedFrom);

            var after = await XminByDayAsync(connection, Child, ct);
            Assert.Equal(partialBefore, after[day]);
            var older = after.Where(d => d.Key < day).Select(d => d.Value).ToList();
            var newer = after.Where(d => d.Key > day).Select(d => d.Value).ToList();
            Assert.NotEmpty(older);
            Assert.NotEmpty(newer);
            Assert.True(newer.Max() < older.Min(),
                $"the newer part must be written before the older one: the newer part's last transaction is {newer.Max()}, the older part's first is {older.Min()}");
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10720 item 4, the review of #10754: a lock retry reads the partial day again, as it reads the floor again. The first
    /// attempt answers 55P03, the interval hourly's retention moves its oldest bucket into the middle of a later day D2 during the wait,
    /// and the retry finds that D2 is the partial day the day-grain daily holds. It plans the range again around D2, says so, and leaves
    /// D2's row untouched while the days either side are refreshed. A retry that kept the first read would refresh D2 from the partial day.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_RetriedAfterAConcurrentRefresh_ReadsThePartialDayAgain()
    {
        var moved = D0.AddDays(8);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await PinMergeRefreshOffAsync(connection, ct);
            var before = await XminByDayAsync(connection, Child, ct);
            var relation = await ResolveAsync(connection, Child, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockChild = new NpgsqlCommand($"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE", other, hold))
            {
                await lockChild.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var notices = new List<string>();
            var waits = 0;
            await RollupBackfill.RunSliceResultAtAsync(
                connection, Child, D0.AddDays(7), D0.AddDays(10), new RefreshDisclosure(notices.Add), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, moved.AddHours(10), ct).GetAwaiter().GetResult();
                });

            Assert.Equal(1, waits);
            Assert.Equal(moved.AddHours(10), await OldestAsync(connection, Hourly, ct));
            var notice = Assert.Single(notices);
            Assert.Contains(moved.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), notice, StringComparison.Ordinal);

            var after = await XminByDayAsync(connection, Child, ct);
            Assert.Equal(before[moved], after[moved]);
            Assert.NotEqual(before[moved.AddDays(-1)], after[moved.AddDays(-1)]);
            Assert.NotEqual(before[moved.AddDays(1)], after[moved.AddDays(1)]);
        });
    }

    /// <summary>#10813: the newer part waits on a concurrent refresh (55P03) and the interval hourly's retention moves its oldest bucket
    /// to the midnight after the partial day D during the wait. D is then no longer the partial day, so the older part is planned again.
    /// The interval daily holds no row for D, so a plan that reaches D rebuilds it from nothing and deletes the totals the day-grain daily
    /// holds. The older part is planned again up to D, so D keeps its row and the days below it are still refreshed.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_WhenThePartialDayMovesBeforeTheOlderPart_KeepsTheDayItWasLeftAlone()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var snapshotBefore = await SnapshotAsync(connection, Child, ct);
            var before = await XminByDayAsync(connection, Child, ct);
            Assert.True(snapshotBefore.ContainsKey(day));
            var relation = await ResolveAsync(connection, Child, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            /* SHARE mode blocks the refresh's writes to the day-grain daily and lets the partial-day and floor reads through. */
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockChild = new NpgsqlCommand($"LOCK TABLE {relation} IN SHARE MODE", other, hold))
            {
                await lockChild.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var waits = 0;
            await RollupBackfill.RunSliceResultAtAsync(
                connection, Child, D0, D0.AddDays(Days), PartialDayNotice(day), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, day.AddDays(1), ct).GetAwaiter().GetResult();
                });

            Assert.Equal(1, waits);
            Assert.Equal(day.AddDays(1), await OldestAsync(connection, Hourly, ct));

            var snapshotAfter = await SnapshotAsync(connection, Child, ct);
            Assert.True(snapshotAfter.ContainsKey(day), "the day the refresh left alone lost its row");
            Assert.Equal(snapshotBefore[day], snapshotAfter[day]);

            var after = await XminByDayAsync(connection, Child, ct);
            Assert.Equal(before[day], after[day]);
            Assert.NotEqual(before[D0], after[D0]);
            Assert.NotEqual(before[day.AddDays(1)], after[day.AddDays(1)]);
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10809 item 1: the repair line names only what ran. The newer part waits on a concurrent refresh (55P03), and during the wait
    /// the interval daily's days below the partial day D are dropped, so the older part's floor read lands past D and the older part is
    /// skipped. The line the repair prints for that result says it re-materialized from the day after D, names the part below as left as it
    /// is, and does not claim the window's own start. The rows agree: the days below D keep their transaction ids, the days above D do not.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_WhenTheOlderPartIsSkipped_TheRepairLineDoesNotClaimIt()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            await PinMergeRefreshOffAsync(connection, ct);
            var before = await XminByDayAsync(connection, Child, ct);
            var relation = await ResolveAsync(connection, Child, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockChild = new NpgsqlCommand($"LOCK TABLE {relation} IN SHARE MODE", other, hold))
            {
                await lockChild.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var parentRelation = await ResolveAsync(connection, Parent, ct);
            var waits = 0;
            var to = D0.AddDays(Days);
            var result = await RollupBackfill.RunSliceResultAtAsync(
                connection, Child, D0, to, PartialDayNotice(day), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    using var drop = new NpgsqlCommand($"DELETE FROM {parentRelation} WHERE bucket < $1", other);
                    drop.Parameters.AddWithValue(day);
                    drop.ExecuteNonQuery();
                });

            Assert.Equal(1, waits);
            Assert.False(result.Skipped);
            Assert.Equal(day.AddDays(1), result.RefreshedFrom);
            Assert.Equal(new[] { day }, result.LeftAloneDays);

            var line = PerformanceMonitor.Darling.Service.DarlingCliCommands.RepairOkLine(Child, D0, to, result.RefreshedFrom, result.LeftAloneDays);
            Assert.Contains($"re-materialized {day.AddDays(1):yyyy-MM-dd HH:mm} .. {to:yyyy-MM-dd HH:mm} UTC", line, StringComparison.Ordinal);
            Assert.DoesNotContain($"re-materialized {D0:yyyy-MM-dd}", line, StringComparison.Ordinal);
            Assert.Contains($"{D0:yyyy-MM-dd HH:mm} .. {day.AddDays(1):yyyy-MM-dd HH:mm} UTC lies below its refresh floor and was left as it is", line, StringComparison.Ordinal);

            var after = await XminByDayAsync(connection, Child, ct);
            Assert.Equal(before[D0], after[D0]);
            Assert.Equal(before[day], after[day]);
            Assert.NotEqual(before[day.AddDays(1)], after[day.AddDays(1)]);
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10720 item 3: the corrected hourly keeps 90 days and reads the 7-day interval hourly, so a forced repair over the days the
    /// interval hourly no longer holds must not empty them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheCorrectedHourly_OverDaysTheIntervalHourlyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, CorrectedHourly, ct);
            Assert.Equal(Days, before.Count);

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, CorrectedHourly, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            AssertSame(before, await SnapshotAsync(connection, CorrectedHourly, ct), "a repair of the corrected hourly over the whole range");
        });
    }

    /// <summary>#10720 item 3: a corrected daily with no copy marker has no floor of its own, and keeps the days its 7-day source lost.</summary>
    [Fact]
    public async Task ForcedRepair_OfAnUnmarkedCorrectedDaily_OverDaysTheIntervalHourlyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            Assert.Null(await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct));
            var before = await SnapshotAsync(connection, CorrectedDaily, ct);
            Assert.Equal(Days, before.Count);

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, CorrectedDaily, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            AssertSame(before, await SnapshotAsync(connection, CorrectedDaily, ct), "a repair of the corrected daily over the whole range");
        });
    }

    /// <summary>#10720 item 7: the clamp must not skip the days above the floor. One raw row on a day the hourly holds changes, and a forced
    /// repair of the hourly and the interval daily puts the new value in the interval daily for that day while every day below the floor
    /// stays as it was.</summary>
    [Fact]
    public async Task ForcedRepair_OverTheDaysAboveTheFloor_RebuildsThemFromTheChangedSource()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var sumBefore = await SumExecutionCountAsync(connection, Parent, day, ct);
            await ChangeRawRowAsync(connection, day, ct);

            await RollupBackfill.RepairAsync(connection, Hourly, day, day.AddDays(1), Silent(), ct);
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);

            Assert.Equal(sumBefore + ChangedBy, await SumExecutionCountAsync(connection, Parent, day, ct));
            var after = await SnapshotAsync(connection, Parent, ct);
            AssertSame(before.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value),
                after.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value), "the days other than the changed day");
        });
    }

    /// <summary>#10720 item 7: the day-grain daily's floor is not always the end of time. After the interval daily takes the changed value
    /// for a day above its floor, a forced repair of the day-grain daily over the whole range puts that value in it.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverTheDaysAboveTheFloor_RebuildsThemFromTheChangedSource()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Child, ct);
            await ChangeRawRowAsync(connection, day, ct);
            await RollupBackfill.RepairAsync(connection, Hourly, day, day.AddDays(1), Silent(), ct);
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);

            var after = await SnapshotAsync(connection, Child, ct);
            Assert.NotEqual(before[day], after[day]);
            AssertSame(before.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value),
                after.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value), "the days other than the changed day");
        });
    }

    /// <summary>#10720 item 7: a forced repair of the interval daily waits out a concurrent refresh of it (its materialization is locked and
    /// the session gives up a lock wait at once, so the first attempt answers 55P03). During the wait the interval hourly's retention
    /// drops three more days and the lock is released. The retry reads the floor again, so the days the retention dropped keep the rows the
    /// interval daily holds. A retry on the floor read before the wait would refresh them from an empty source.</summary>
    [Fact]
    public async Task ForcedRepair_RetriedAfterAConcurrentRefresh_ReadsTheFloorAgain()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var relation = await ResolveAsync(connection, Parent, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockParent = new NpgsqlCommand($"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE", other, hold))
            {
                await lockParent.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var waits = 0;
            await RollupBackfill.RunSliceResultAtAsync(
                connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, WholeEdge.AddDays(3), ct).GetAwaiter().GetResult();
                });
            Assert.Equal(1, waits);
            Assert.Equal(WholeEdge.AddDays(3), await OldestAsync(connection, Hourly, ct));

            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a retry after a concurrent refresh and a retention drop");
        });
    }

    /// <summary>#10720 item 7, the marked corrected daily: its floor is the copy marker's, raised to the interval hourly's oldest day
    /// (#10626). The first attempt answers 55P03, retention drops three more days of the interval hourly during the wait, and the retry
    /// reads the marker's floor again, so those days keep the rows the corrected daily holds. A retry on the floor read before the
    /// wait would refresh them from an empty source.</summary>
    [Fact]
    public async Task ForcedRepair_OfAMarkedCorrectedDaily_RetriedAfterAConcurrentRefresh_ReadsTheFloorAgain()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await LegacyQueryStoreHourlyFreezeTests.WriteMarkerAsync(
                connection, new QueryStoreDailyCopyMarker(D0, D0, D0, QueryStoreDailyCopyMarker.Done), ct);
            Assert.NotNull(await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct));
            var before = await SnapshotAsync(connection, CorrectedDaily, ct);
            Assert.Equal(Days, before.Count);
            var relation = await ResolveAsync(connection, CorrectedDaily, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockDaily = new NpgsqlCommand($"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE", other, hold))
            {
                await lockDaily.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var waits = 0;
            await RollupBackfill.RunSliceResultAtAsync(
                connection, CorrectedDaily, D0, D0.AddDays(Days), Silent(), RetentionClock, ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, WholeEdge.AddDays(3), ct).GetAwaiter().GetResult();
                });
            Assert.Equal(1, waits);
            Assert.Equal(WholeEdge.AddDays(3), await OldestAsync(connection, Hourly, ct));

            AssertSame(before, await SnapshotAsync(connection, CorrectedDaily, ct), "a retry of a marked corrected daily after a retention drop");
        });
    }

    /// <summary>#10775: the interval daily's repair builds the interval hourly's partial first day D from the hours the hourly held, and
    /// the interval hourly's retention then moves past D. Its oldest bucket is no longer on D, so the day-grain daily's refresh cannot
    /// find D from it, and a forced refresh of the day-grain daily over D would read the partial interval daily row as a whole day. The
    /// day the interval daily built from part of a day is remembered, and the day-grain daily keeps what it holds for it.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverAPartialDayTheHourlyHasMovedPast_KeepsTheDayItHolds()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.True(childBefore.ContainsKey(day));
            Assert.False((await SnapshotAsync(connection, Parent, ct)).ContainsKey(day));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(28L, (await SnapshotAsync(connection, Parent, ct))[day].Rows);   // the partial day, hours 10 to 23
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));

            /* Retention moves the hourly's oldest bucket to the midnight of the next day: D is no longer the hourly's partial day. */
            await RetainFromAsync(connection, D0.AddDays(6), ct);
            Assert.Equal(D0.AddDays(6), await OldestAsync(connection, Hourly, ct));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), PartialDayNotice(day), RetentionClock, ct)).Skipped);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "a repair of the day-grain daily over the day the interval daily built partial");
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10775: a recorded day that the interval daily later rebuilds from an interval hourly that holds the whole day is whole
    /// now. It leaves the record, so the next forced refresh of the day-grain daily takes the rebuilt day instead of skipping it forever.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverARecordedDayRebuiltWhole_RefreshesIt()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var dayBefore = (await SnapshotAsync(connection, Child, ct))[day];
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));

            /* The hourly holds the whole day again (a restore of the raw rows), with one row changed so a rebuild shows. */
            await using (var clear = new NpgsqlCommand(
                "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
            {
                clear.Parameters.AddWithValue(ServerId);
                clear.Parameters.AddWithValue(day);
                clear.Parameters.AddWithValue(day.AddDays(1));
                await clear.ExecuteNonQueryAsync(ct);
            }

            await InsertDayAsync(connection, day, ct);
            await ChangeRawRowAsync(connection, day, ct);
            await RefreshAsync(connection, Hourly, day, day.AddDays(1), ct);
            Assert.Equal(day, await OldestAsync(connection, Hourly, ct));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(48L, (await SnapshotAsync(connection, Parent, ct))[day].Rows);
            Assert.Empty(await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));

            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.NotEqual(dayBefore, (await SnapshotAsync(connection, Child, ct))[day]);
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10775: the record keeps only days the interval daily still holds. A day past the interval daily's retention span is kept
    /// while a chunk still holds it (retention drops whole chunks), and leaves the record, and its row, once the interval daily holds
    /// nothing at or below it.</summary>
    [Fact]
    public async Task PartialDayRecord_IsPrunedOnceItsDayLeavesTheIntervalDaily()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, RetentionClock));

            var pastRetention = day.AddDays(13);
            Assert.Equal(new[] { day }, await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, pastRetention));   // the interval daily still holds it

            await DropChunksAsync(connection, Parent, D0.AddDays(6), ct);
            Assert.True(await OldestAsync(connection, Parent, ct) > day);

            Assert.Empty(await TimescaleSupport.ReadIntervalDailyPartialDaysAsync(connection, ct, pastRetention));
            await using var rows = new NpgsqlCommand(
                $"SELECT count(*) FROM collect.collector_state WHERE collector_name = '{TimescaleSupport.IntervalDailyPartialDaysOwner}'", connection);
            Assert.Equal(0L, (long)(await rows.ExecuteScalarAsync(ct))!);
        }, oneDayParentChunks: true, dropParentDayAfterChild: day);
    }

    /// <summary>#10804 review: a day-grain refresh that ran nothing because the range lay wholly inside a partial day gives the partial day as its
    /// reason, not a refresh floor of the next day, so the heal, floor-gap and chase log lines that print <see cref="RefreshResult.SkipReason"/>
    /// name the real cause. A range that runs around the day reports the day as left alone, which the chase's day count leaves out. The
    /// day is the interval hourly's partial day, and then a recorded one after the hourly's retention moved past it (#10775).</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverOnlyAPartialDay_NamesTheDayAsTheReason_AndReportsTheDaysItLeftAlone()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var inside = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(1), PartialDayNotice(day), RetentionClock, ct);
            Assert.True(inside.Skipped);
            Assert.Contains(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), inside.SkipReason, StringComparison.Ordinal);
            Assert.DoesNotContain("refresh floor", inside.SkipReason, StringComparison.Ordinal);
            Assert.Equal(new[] { day }, inside.LeftAloneDays);

            var around = await RollupBackfill.RepairResultAtAsync(connection, Child, D0, D0.AddDays(Days), PartialDayNotice(day), RetentionClock, ct);
            Assert.False(around.Skipped);
            Assert.Equal(new[] { day }, around.LeftAloneDays);

            /* The interval daily builds the day partial and records it, then the hourly's retention moves past it: nothing but the record finds it. */
            Assert.False((await RollupBackfill.RepairResultAtAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), RetentionClock, ct)).Skipped);
            await RetainFromAsync(connection, D0.AddDays(6), ct);
            var recorded = await RollupBackfill.RepairResultAtAsync(connection, Child, day, day.AddDays(1), PartialDayNotice(day), RetentionClock, ct);
            Assert.True(recorded.Skipped);
            Assert.Contains(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), recorded.SkipReason, StringComparison.Ordinal);
            Assert.Equal(new[] { day }, recorded.LeftAloneDays);
        }, dropParentDayAfterChild: day);
    }

    private static RefreshDisclosure Silent() => new(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));

    /// <summary>Silent except for the one notice a day-grain refresh over the partial day <paramref name="day"/> gives (#10720).</summary>
    private static RefreshDisclosure PartialDayNotice(DateTime day) => new(message =>
    {
        if (!message.Contains(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal))
        {
            Assert.Fail($"the refresh degraded unexpectedly: {message}");
        }
    });

    private static void AssertSame(IReadOnlyDictionary<DateTime, (long Rows, string Hash)> before, IReadOnlyDictionary<DateTime, (long Rows, string Hash)> after, string what)
    {
        var diffs = before.Keys.Union(after.Keys).OrderBy(d => d)
            .Where(d => !before.TryGetValue(d, out var b) || !after.TryGetValue(d, out var a) || b != a)
            .Select(d => $"{d:yyyy-MM-dd} {(before.TryGetValue(d, out var b) ? b.Rows.ToString(CultureInfo.InvariantCulture) : "none")} -> {(after.TryGetValue(d, out var a) ? a.Rows.ToString(CultureInfo.InvariantCulture) : "none")} rows")
            .ToArray();
        Assert.True(diffs.Length == 0, $"{what} changed the days: {string.Join(", ", diffs)}");
    }

    /// <summary>Seeds eleven whole days, refreshes the chain, drops the interval hourly's days below <paramref name="sourceEdge"/> the way
    /// retention does (its chunks, and the rows a chunk's width leaves), and hands the body a store whose interval daily holds days its
    /// source does not.</summary>
    private static async Task RunAsync(DateTime sourceEdge, Func<NpgsqlConnection, CancellationToken, Task> body,
        bool oneDayParentChunks = false, DateTime? parentWithoutDay = null, DateTime? dropParentDayAfterChild = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10684 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        ScratchConnectionString.Value = scratch.ConnectionString;
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10684 tests need TimescaleDB.");

            /* The interval daily's materialization is wider than a day, and retention drops whole chunks only. One-day chunks let a
               test drop the interval daily's oldest days the way its own retention does. */
            if (oneDayParentChunks)
            {
                await using var narrow = new NpgsqlCommand(
                    $"SELECT set_chunk_time_interval('{await ResolveAsync(connection, Parent, ct)}'::regclass, INTERVAL '1 day')", connection);
                await narrow.ExecuteScalarAsync(ct);
            }

            for (var i = 0; i < Days; i++)
            {
                await InsertDayAsync(connection, D0.AddDays(i), ct);
            }

            await RefreshAsync(connection, Hourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedHourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedDaily, D0, D0.AddDays(Days), ct);
            if (parentWithoutDay is DateTime without)
            {
                await RefreshAsync(connection, Parent, D0, without, ct);
                await RefreshAsync(connection, Parent, without.AddDays(1), D0.AddDays(Days), ct);
            }
            else
            {
                await RefreshAsync(connection, Parent, D0, D0.AddDays(Days), ct);
            }

            await RefreshAsync(connection, Child, D0, D0.AddDays(Days), ct);
            if (dropParentDayAfterChild is DateTime parentDay)
            {
                /* The interval daily holds no row for the day while the day-grain daily built from it still does. */
                await using var remove = new NpgsqlCommand($"DELETE FROM {await ResolveAsync(connection, Parent, ct)} WHERE bucket = $1", connection);
                remove.Parameters.AddWithValue(parentDay);
                await remove.ExecuteNonQueryAsync(ct);
            }

            await RetainFromAsync(connection, sourceEdge, ct);

            Assert.Equal(sourceEdge >= D0.AddDays(Days) ? null : sourceEdge, await OldestAsync(connection, Hourly, ct));

            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Retention: the chunks below the edge go from raw and from the hourly (drop_chunks on a continuous aggregate takes its
    /// materialization), and the daily keeps what it built. A chunk that straddles the edge keeps its rows, so what is left of
    /// raw below the edge is deleted and the hourly refreshed over it: the hourly then holds nothing below the edge.</summary>
    private static async Task RetainFromAsync(NpgsqlConnection connection, DateTime sourceEdge, CancellationToken ct)
    {
        await DropChunksAsync(connection, "query_store_stats", sourceEdge, ct);
        await DropChunksAsync(connection, Hourly, sourceEdge, ct);
        await using (var trim = new NpgsqlCommand(
            "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time < $2", connection))
        {
            trim.Parameters.AddWithValue(ServerId);
            trim.Parameters.AddWithValue(sourceEdge);
            await trim.ExecuteNonQueryAsync(ct);
        }

        await RefreshAsync(connection, Hourly, D0, sourceEdge.Date.AddDays(1), ct);
    }

    /// <summary>Migrates, enables TimescaleDB, builds every aggregate with its real policy, then stops the scheduler
    /// so only the explicit refreshes in the tests run. False when TimescaleDB is not available.</summary>
    private static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);

        /* #1922: CREATE EXTENSION can end the backend it runs on when timescaledb is on disk but not preloaded,
           so it runs on the probe's own connection, never on the one these tests keep using. */
        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return true;
    }

    /// <summary>One whole day of raw: 24 hours, two queries an hour, each hour its own Query Store interval.</summary>
    private static async Task InsertDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT (extract(epoch FROM $1::timestamp)::bigint * 100) + h * 10 + q, $1::timestamp + (h * interval '1 hour') + interval '30 minutes', $2::int, $3::text, 'FloorDb', 100 + q, 1000 + q,
    'Regular', $1::timestamp, 'mod', md5('floor' || q), 10 + h, 500 + h, 300, 900, 700, 'PRIMARY', (extract(epoch FROM $1::timestamp)::bigint / 3600) + h, $1::timestamp + (h * interval '1 hour')
FROM generate_series(0, 23) AS h CROSS JOIN generate_series(0, 1) AS q", connection);
        seed.Parameters.AddWithValue(day);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ResolveAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    /// <summary>Retention's drop: whole chunks older than <paramref name="olderThan"/> of the table or continuous aggregate named.</summary>
    private static async Task DropChunksAsync(NpgsqlConnection connection, string relation, DateTime olderThan, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"SELECT count(*) FROM drop_chunks('collect.{relation}'::regclass, older_than => $1::timestamp)", connection);
        drop.Parameters.AddWithValue(olderThan);
        await drop.ExecuteScalarAsync(ct);
    }

    private static async Task<long> SumExecutionCountAsync(NpgsqlConnection connection, string view, DateTime day, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT coalesce(sum(execution_count), 0)::bigint FROM {await ResolveAsync(connection, view, ct)} WHERE server_id = $1 AND date_trunc('day', bucket) = $2", connection);
        read.Parameters.AddWithValue(ServerId);
        read.Parameters.AddWithValue(day);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Raises the execution count of one raw row of <paramref name="day"/> (hour 3, first query) by <see cref="ChangedBy"/>.</summary>
    private static async Task ChangeRawRowAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var change = new NpgsqlCommand(
            "UPDATE collect.query_store_stats SET execution_count = execution_count + $3 WHERE server_id = $1 AND collection_time = $2::timestamp + interval '3 hours 30 minutes' AND query_id = 100", connection);
        change.Parameters.AddWithValue(ServerId);
        change.Parameters.AddWithValue(day);
        change.Parameters.AddWithValue(ChangedBy);
        Assert.Equal(1, await change.ExecuteNonQueryAsync(ct));
    }

    private static async Task<DateTime?> OldestAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT min(bucket) FROM {await ResolveAsync(connection, view, ct)} WHERE server_id = $1", connection);
        read.Parameters.AddWithValue(ServerId);
        return await read.ExecuteScalarAsync(ct) as DateTime?;
    }

    /// <summary>Pins the session's merge refresh off (#10809): a merge refresh can keep a row's transaction id when the rewrite leaves
    /// the row unchanged, so the id checks would read a correct refresh as one that skipped the day.</summary>
    private static async Task PinMergeRefreshOffAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var pin = new NpgsqlCommand("SET timescaledb.enable_merge_on_cagg_refresh = off", connection);
        await pin.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The highest transaction id that wrote a row of each day of <paramref name="view"/>: a refresh that rewrites a day gives it a
    /// newer id, and a day it leaves alone keeps its old one. Ids count up for the session's own writes, so they order the parts of one
    /// refresh.</summary>
    private static async Task<IReadOnlyDictionary<DateTime, long>> XminByDayAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var relation = await ResolveAsync(connection, view, ct);
        await using var read = new NpgsqlCommand(
            $"SELECT date_trunc('day', t.bucket), max(t.xmin::text::bigint) FROM {relation} AS t WHERE t.server_id = $1 GROUP BY 1 ORDER BY 1", connection);
        read.Parameters.AddWithValue(ServerId);
        var result = new Dictionary<DateTime, long>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result[reader.GetDateTime(0)] = reader.GetInt64(1);
        }

        return result;
    }

    /// <summary>Per day: the row count and a hash of the rows' text, read from the aggregate's materialization.</summary>
    private static async Task<IReadOnlyDictionary<DateTime, (long Rows, string Hash)>> SnapshotAsync(
        NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var relation = await ResolveAsync(connection, view, ct);
        await using var read = new NpgsqlCommand($@"
SELECT date_trunc('day', t.bucket) AS day, count(*), md5(string_agg(t::text, E'\n' ORDER BY t::text))
FROM {relation} AS t WHERE t.server_id = $1 GROUP BY 1 ORDER BY 1", connection);
        read.Parameters.AddWithValue(ServerId);
        var result = new Dictionary<DateTime, (long, string)>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result[reader.GetDateTime(0)] = (reader.GetInt64(1), reader.GetString(2));
        }

        return result;
    }
}
