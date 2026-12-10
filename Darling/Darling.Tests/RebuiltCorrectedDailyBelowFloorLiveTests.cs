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
/// #10343: a frozen store (the legacy Query Store hourly's policy detached, the corrected daily copy whole at its floor F) whose
/// corrected daily is rebuilt. After the legacy hourly's CASCADE the legacy daily is empty, so the copy's heal has nothing to copy
/// below F, and the slice runner clamps the corrected daily at F. A raw table that still holds days below F (a long Query Store raw
/// retention, or a raw purge held back) then leaves those days absent from the corrected daily, which is the only daily the router
/// reads on a frozen store. A rebuilt corrected daily has to hold every day raw holds.
///
/// <para>A real migrated store with its real continuous aggregates and no background workers, so every bucket the rebuilt daily
/// holds came from the refill. The copy's marker is written the way #10227 leaves a whole copy, at an F the test picks.</para>
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RebuiltCorrectedDailyBelowFloorLiveTests
{
    private const string Raw = "query_store_stats";

    private const string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;

    private const string LegacyHourly = TimescaleSupport.QueryStoreStatsHourlyView;

    private const int SetupTimeoutSeconds = 120;

    /// <summary>Two raw rows a day, twelve hours apart, this many days back.</summary>
    private const int RawDays = 30;

    /// <summary>F sits this many days before today.</summary>
    private const int FloorDaysBack = 12;

    private const int MaxPasses = 120;

    private static readonly TimeSpan Budget = TimeSpan.FromHours(1);

    private static Task<(long FreeBytes, string? Error)> Plenty(CancellationToken _) => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null));

    /// <summary>The reaching setup: raw holds <see cref="RawDays"/> days, F is <see cref="FloorDaysBack"/> days back, so raw holds
    /// the days below F. The corrected daily is rebuilt and refilled, and the copy's heal runs as the Periodic pass runs it. Every
    /// whole day raw holds (before today's open day) is read back from the corrected daily with its raw execution count. Raw's
    /// oldest row falls mid-day, so that day is held in part by raw and the source: the legacy daily is empty, so nothing holds it
    /// whole and it stays out of the corrected daily (a rebuild from a partial day would write a partial sum).</summary>
    [Fact]
    public async Task ARebuiltCorrectedDaily_OnAFrozenStore_HoldsTheWholeDaysBelowF_ThatRawStillHolds()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await FreezeAsync(connection, floor, now);

            var slices = await RebuildTheCorrectedDailyAsync(connection);

            Assert.True(slices.Count > 0, "the refill must run slices over the rebuilt corrected daily");
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
            Assert.True(oldestRaw > oldestRaw.Date, $"the seed's oldest raw row must fall mid-day; it is {oldestRaw:O}");
            var partialDay = oldestRaw.Date;
            var rawDays = (await DayCountsAsync(connection, $"collect.{Raw}", "collection_time", "execution_count", now.Date))
                .Where(d => d.Key > partialDay).ToDictionary(d => d.Key, d => d.Value);
            var held = await DayCountsAsync(connection, $"collect.{CorrectedDaily}", "bucket", "execution_count_sum", now.Date);
            var belowF = rawDays.Keys.Count(d => d < floor);
            Assert.True(belowF >= 10, $"raw must hold at least ten whole days below F; it holds {belowF}");

            var missing = rawDays.Keys.Where(d => !held.ContainsKey(d)).OrderBy(d => d).ToList();
            Assert.True(missing.Count == 0,
                $"the rebuilt corrected daily must hold every whole day raw holds; it misses {missing.Count} of {rawDays.Count}, {belowF} of them below F {floor:yyyy-MM-dd}: "
                + string.Join(", ", missing.Select(d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture))));

            var wrong = rawDays.Where(d => held[d.Key] != d.Value).Select(d => $"{d.Key:yyyy-MM-dd} raw {d.Value} corrected {held[d.Key]}").ToList();
            Assert.True(wrong.Count == 0, "the rebuilt corrected daily's execution counts must equal raw's: " + string.Join("; ", wrong));
            Assert.False(held.ContainsKey(partialDay), $"the partial first day {partialDay:yyyy-MM-dd} has no legacy row to keep, so the refresh must not write a partial sum for it");
        });
    }

    /// <summary>
    /// The review fix on #10343: a frozen store whose legacy daily is intact (the legacy hourly was never rebuilt) and whose corrected
    /// daily is rebuilt, so the refill's refresh starts below F, and the copy's heal runs after it as the Periodic pass runs it.
    /// Raw's oldest row falls mid-day, so raw and the source hold that day only in part: it keeps the copy's legacy row, and a
    /// refresh from that day's midnight would write a partial sum the heal then leaves alone. The whole days from the next midnight to
    /// F are rebuilt from the source, so they hold corrected values where the legacy daily holds its own (the heal's rule: a whole
    /// day gets corrected values, a partial day keeps the legacy copy). The legacy daily's values differ from the source's here (raw's
    /// execution counts were doubled before the legacy rollups were refreshed), so each row says which of the two it came from.
    /// </summary>
    [Fact]
    public async Task ARebuiltCorrectedDaily_OnAFrozenStoreWithAnIntactLegacyDaily_KeepsThePartialFirstDay_AndRebuildsTheWholeDaysBelowF()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
            Assert.True(oldestRaw > oldestRaw.Date, $"the seed's oldest raw row must fall mid-day; it is {oldestRaw:O}");
            var partialDay = oldestRaw.Date;
            var firstWhole = partialDay.AddDays(1);

            /* The legacy rollups are refreshed from raw after its counts double, so the legacy daily holds 2x the source's values. */
            await ExecuteAsync(connection, $"UPDATE collect.{Raw} SET execution_count = execution_count * 2");
            foreach (var legacy in new[] { LegacyHourly, TimescaleSupport.QueryStoreStatsDailyView })
            {
                await ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{legacy}', '{partialDay.AddDays(-1):yyyy-MM-dd HH:mm:ss}'::timestamp, '{now.Date.AddDays(2):yyyy-MM-dd HH:mm:ss}'::timestamp)");
            }

            var legacyDays = await DayCountsAsync(connection, $"collect.{TimescaleSupport.QueryStoreStatsDailyView}", "bucket", "execution_count_sum", now.Date);
            Assert.True(legacyDays.ContainsKey(partialDay) && legacyDays.Count >= RawDays - 1, "the legacy daily must be intact, from the partial first day up");
            await FreezeAsync(connection, floor, now, legacyDailyEmpty: false);

            var slices = await RebuildTheCorrectedDailyAsync(connection);

            Assert.True(slices.Count > 0, "the refill must run slices over the rebuilt corrected daily");
            var wholeDays = legacyDays.Keys.Where(d => d >= firstWhole && d < floor).OrderBy(d => d).ToList();
            Assert.True(wholeDays.Count >= 10, $"the store must hold at least ten whole days from the next midnight to F; it holds {wholeDays.Count}");

            var after = await DayCountsAsync(connection, $"collect.{CorrectedDaily}", "bucket", "execution_count_sum", floor);
            var source = await DayCountsAsync(connection, $"collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}", "bucket", "execution_count", floor);

            /* The partial first day is the copy's: the refill leaves it, and the heal after it copies the legacy row. A refresh from the
               day's midnight would have written the source's partial sum, and the heal does not replace a day the corrected daily holds. */
            Assert.True(after.TryGetValue(partialDay, out var partial), $"the partial first day {partialDay:yyyy-MM-dd} must hold the copied legacy row");
            Assert.True(partial == legacyDays[partialDay],
                $"the partial first day {partialDay:yyyy-MM-dd} must keep its legacy row {legacyDays[partialDay]}; the corrected daily holds {partial}, the source's partial sum is {source[partialDay]}");

            var notRebuilt = wholeDays.Where(d => !after.TryGetValue(d, out var v) || v != source[d]).Select(d => $"{d:yyyy-MM-dd} source {source[d]} corrected {(after.TryGetValue(d, out var v) ? v : -1)}").ToList();
            Assert.True(notRebuilt.Count == 0, "the whole days below F must hold the source's corrected values, not the legacy daily's: " + string.Join("; ", notRebuilt));
            Assert.All(wholeDays, d => Assert.NotEqual(legacyDays[d], after[d]));

            /* The clamp for a refresh that starts at the source's oldest row: the first midnight the source and raw both hold whole. */
            /* One clock for the expected floor and the read, so a run that crosses the moment a chunk becomes eligible compares one floor. */
            var readAt = DateTime.UtcNow;
            Assert.Equal(await RaisedPastTheDroppableChunkAsync(connection, firstWhole, readAt), await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, oldestRaw, default, utcNow: readAt));
        });
    }

    /// <summary>The default setup: the interval hourly (the corrected daily's source) reaches below F, and raw starts at or above F
    /// (a purge to the default raw retention). The rebuilt corrected daily holds the days from F up and nothing below it: the same
    /// rows the clamp at F always gave.</summary>
    [Fact]
    public async Task ARebuiltCorrectedDaily_WhenRawStartsAtOrAboveF_StaysClampedAtF()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);

            /* A raw purge: drop_chunks makes no invalidation, so the interval hourly keeps its days. */
            await ExecuteAsync(connection, $"SELECT drop_chunks('collect.{Raw}', older_than => now() AT TIME ZONE 'UTC' - interval '{FloorDaysBack} days')");
            var rawFloor = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
            var floor = rawFloor.Date;
            var source = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"))!;
            Assert.True(source < floor.AddDays(-5), $"the source must reach well below F for the clamp to bite; it starts {source:O}, F is {floor:O}");
            await FreezeAsync(connection, floor, now);

            /* The clamp the slice runner reads for a range that starts at the source's oldest row: F, as it always was. As of the
               retention clock (#11094): the real clock reads F only on the dates when no chunk of the interval hourly that the retention could
               drop ends above F. */
            Assert.Equal(floor, await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, source, default, utcNow: RetentionClockAt(floor)));

            var slices = await RebuildTheCorrectedDailyAsync(connection);

            Assert.True(slices.Count > 0, "the refill must run slices over the rebuilt corrected daily");

            /* #10720: a slice wholly below F runs nothing, so the refill does not count it as a slice run or hand it to the slice hook. */
            var belowF = slices.Where(s => s.To <= floor).ToList();
            Assert.True(belowF.Count == 0,
                "the refill reported slices wholly below F as run: " + string.Join(", ", belowF.Select(s => $"{s.From:yyyy-MM-dd}..{s.To:yyyy-MM-dd}")));
            var held = await DayCountsAsync(connection, $"collect.{CorrectedDaily}", "bucket", "execution_count_sum", now.Date);
            Assert.True(held.Count > 0, "the corrected daily must hold the days from F up");
            Assert.True(held.Keys.All(d => d >= floor), $"the corrected daily must hold nothing below F {floor:O}; it holds {held.Keys.Min():O}");
        });
    }

    /// <summary>Raw holds days below F, but the store is not frozen: the copy is whole with the legacy hourly's policy still attached,
    /// or the policy is detached with the copy still running. The legacy daily may hold the days below F in either, so the clamp stays
    /// at F, and so does it for a range that starts above F.</summary>
    [Fact]
    public async Task TheClamp_OnAStoreThatIsNotFrozen_StaysAtF_WhateverRawHolds()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            var below = now.Date.AddDays(-RawDays);

            /* As of the retention clock (#11094): no chunk of the interval hourly above F is one the retention could drop, whatever the date. */
            var clock = RetentionClockAt(floor);

            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));
            Assert.Equal(floor, await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, below, default, utcNow: clock));

            await ExecuteAsync(connection, TimescaleSupport.RemoveFrozenRollupRefreshPolicySql(LegacyHourly));
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor.AddDays(-3), QueryStoreDailyCopyMarker.Copying));
            Assert.Equal(floor, await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, below, default, utcNow: clock));

            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));
            /* Raw's oldest row falls mid-day on `below`, so the clamp drops to the next midnight, the first day raw and the source hold whole. */
            var readAt = DateTime.UtcNow;
            Assert.Equal(await RaisedPastTheDroppableChunkAsync(connection, below.AddDays(1), readAt), await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, below, default, utcNow: readAt));
            Assert.Equal(floor, await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, floor.AddDays(1), default, utcNow: clock));
        });
    }

    /// <summary>
    /// #10626: a frozen store whose source retention moved the interval hourly's oldest row to the middle of a day D at or above F,
    /// while the corrected daily still holds D whole (from when the source held all of it). A forced repair over [D, D + 1) used to
    /// recompute D from the hours the source still holds and replace its good totals. D's rows must be the same before and after,
    /// and the floor a refresh clamps to is the next midnight, the first day the source holds whole.
    /// </summary>
    [Fact]
    public async Task AForcedRepair_OnAFrozenStore_LeavesADayAboveF_ThatTheSourceHoldsInPart_AsItIs()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await FreezeAsync(connection, floor, now);

            await AssertRepairLeavesADayTheSourceHoldsInPartAsync(connection, now, floor);
        });
    }

    /// <summary>
    /// #10626, the same day and the same repair on a store that is not frozen: the copy done with the legacy hourly's policy still
    /// attached, or the copy still running. The copy's heal covers only the days below F there, so nothing would put D back.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AForcedRepair_OnAStoreThatIsNotFrozen_LeavesADayAboveF_ThatTheSourceHoldsInPart_AsItIs(bool copyDone)
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, copyDone
                ? new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done)
                : new QueryStoreDailyCopyMarker(floor, floor, floor.AddDays(-3), QueryStoreDailyCopyMarker.Copying));
            Assert.NotEqual(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            await AssertRepairLeavesADayTheSourceHoldsInPartAsync(connection, now, floor);
        });
    }

    /// <summary>
    /// #10626: the interval hourly starts mid-day on a day D at or above F, and the corrected daily has no row for D (a rebuilt
    /// corrected daily). Nothing whole is there to overwrite, so the refill materializes D from the part of it the source holds, and
    /// the interval hourly's retention coverage gate reads the corrected daily as reaching D. A floor at D + 1 left D out for good, so
    /// the gate read Short on every run.
    /// </summary>
    [Fact]
    public async Task ARebuiltCorrectedDaily_WhenTheSourceStartsMidDayAtOrAboveF_HoldsThatDay_AndTheCoverageGateIsNotShort()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));
            Assert.NotEqual(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));

            var day = now.Date.AddDays(-5);
            Assert.True(day >= floor, "day D must sit at or above F");
            await using (var dropSource = new NpgsqlCommand(
                $"DELETE FROM {await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(DateTime.SpecifyKind(day.AddHours(12), DateTimeKind.Unspecified));
                await dropSource.ExecuteNonQueryAsync();
            }

            var sourceOldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"))!;
            Assert.True(sourceOldest.Date == day && sourceOldest > day, $"the source must start in the middle of D {day:yyyy-MM-dd}; it starts {sourceOldest:O}");

            await RebuildTheCorrectedDailyAsync(connection);

            var held = await DayHashAsync(connection, day);
            Assert.True(held.Rows > 0, $"the rebuilt corrected daily must hold D {day:yyyy-MM-dd}, the day the source starts in");

            var measure = await TimescaleSupport.MeasureRetentionCoverageAsync(
                connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, "bucket", new[] { CorrectedDaily }, DateTime.UtcNow, default);
            Assert.NotEqual(TimescaleSupport.RetentionCoverage.Short, measure.Verdict);
        });
    }

    /// <summary>
    /// #10720: a copy marker and an interval hourly that holds no row (a collection outage longer than its retention). A forced repair
    /// over the corrected daily's retained days refreshes them from an empty source, and used to delete every one at or above F. The
    /// floor is past the range, so nothing runs and every day keeps its totals.
    /// </summary>
    [Fact]
    public async Task AForcedRepair_WhenTheIntervalHourlyIsEmpty_LeavesEveryCorrectedDailyDay()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            var before = await DayCountsAsync(connection, $"collect.{CorrectedDaily}", "bucket", "execution_count_sum", now.Date.AddDays(1));
            var heldAtOrAboveF = before.Where(d => d.Key >= floor).ToDictionary(d => d.Key, d => d.Value);
            Assert.True(heldAtOrAboveF.Count >= 5, $"the corrected daily must hold several days at or above F; it holds {heldAtOrAboveF.Count}");

            await ExecuteAsync(connection,
                $"DELETE FROM {await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default)}");
            Assert.Null(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"));

            Assert.Equal(DateTime.MaxValue, await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, floor, default));

            await RollupBackfill.RepairAsync(connection, CorrectedDaily, floor, now.Date.AddDays(1), new RefreshDisclosure(_ => { }), default);

            var after = await DayCountsAsync(connection, $"collect.{CorrectedDaily}", "bucket", "execution_count_sum", now.Date.AddDays(1));
            Assert.Equal(before.OrderBy(d => d.Key), after.OrderBy(d => d.Key));
        });
    }

    /// <summary>
    /// #10692 item 1: the interval hourly holds no row (a rebuild that has not refilled, or retention that took every bucket) while the
    /// corrected daily holds days at and above F. A forced repair over those days used to clamp only to F, recompute each day from an
    /// empty source and delete its rows. The floor is now past every range (#10720 gives MaxValue ahead of the newest-day floor this item
    /// first gave, and the test above reads it), so the days are unchanged
    /// and the repair reports the floor it was skipped for.
    /// </summary>
    [Fact]
    public async Task AForcedRepair_WhenTheIntervalHourlyIsEmpty_LeavesTheCorrectedDailyDaysAtOrAboveF_AsTheyAre()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            await ExecuteAsync(connection, $"DELETE FROM {await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default)}");
            Assert.Null(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"));

            var from = now.Date.AddDays(-6);
            var to = now.Date.AddDays(-2);
            Assert.True(from >= floor, "the days must sit at or above F");
            var before = await DaysHashAsync(connection, from, to);
            Assert.True(before.Rows >= 4, $"the corrected daily must hold the days; it holds {before.Rows} rows");

            var result = await RollupBackfill.RepairResultAsync(connection, CorrectedDaily, from, to, new RefreshDisclosure(_ => { }), default);

            Assert.Equal(before, await DaysHashAsync(connection, from, to));
            Assert.True(result.Skipped, "a range the floor leaves out entirely is reported as skipped");
        });
    }

    /// <summary>
    /// #10692 item 2: a range wholly below the floor runs nothing. The refresh used to return as if it had run, so the backfill
    /// command printed that the range was re-materialized and the hole repair counted it as repaired. The result now says it was
    /// skipped and names the floor. The hole repair's own counting (deferred, not repaired, no forced attempt) has no live test: its scan
    /// does not report a hole in a daily's interior in this fixture, so that path is covered by the result type only.
    /// </summary>
    [Fact]
    public async Task ARangeWhollyBelowTheFloor_IsReportedAsSkipped_AndARangeThatReachesTheFloorIsNot()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            var from = now.Date.AddDays(-20);
            var to = now.Date.AddDays(-15);
            var disclosure = new RefreshDisclosure(_ => { });
            /* As of the retention clock (#11094): the real clock raises the floor past F on the dates a chunk of the interval hourly
               that the retention could drop ends above it, and a range over days F reaches is then skipped too. */
            var clock = RetentionClockAt(floor);
            var slice = await RollupBackfill.RunSliceResultAtAsync(connection, CorrectedDaily, from, to, disclosure, clock, default);
            var repair = await RollupBackfill.RepairResultAtAsync(connection, CorrectedDaily, from, to, disclosure, clock, default);
            Assert.True(slice.Skipped && repair.Skipped, "a range wholly below the floor is skipped");
            Assert.Equal(floor, slice.SkippedBelowFloor);
            Assert.Equal(floor, repair.SkippedBelowFloor);

            /* A range that reaches the floor still runs: it is clamped, not skipped. */
            var reaching = await RollupBackfill.RepairResultAtAsync(connection, CorrectedDaily, from, floor.AddDays(2), disclosure, clock, default);
            Assert.False(reaching.Skipped);
        });
    }

    /// <summary>
    /// #10692 item 3: the interval hourly's retention job does not take the copy's lock, so the oldest chunk, once its range end passes
    /// the retention age, can be dropped while a forced refresh runs, and the refresh then recomputes the floor day from nothing. The
    /// floor now moves past an oldest chunk the retention could drop. A repair over days in that chunk leaves the corrected daily
    /// rows as they are (the rows are changed here, so a refresh over them would be seen), and a repair over days in a chunk the
    /// retention cannot drop still refreshes them.
    /// </summary>
    [Fact]
    public async Task AForcedRepair_LeavesTheDaysOfASourceChunkTheRetentionCanDrop_AndStillRefreshesTheDaysOfAChunkItCannot()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var interval = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default);
            var corrected = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, CorrectedDaily, default);
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;

            /* F is the first whole day of raw. */
            var floor = oldestRaw.Date.AddDays(1);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            /* #11094: the chunk is the first one with two days at or above F, and the retention clock is the instant its end passes the
               retention edge by an hour, so the chunk is one the retention can drop and the next chunk (ten days on) is not, whatever
               the date. The chunk ends sit on a fixed grid while F moves with the date, so the oldest chunk is not always the one. */
            var chunks = new List<(DateTime Start, DateTime End)>();
            await using (var read = new NpgsqlCommand($@"
SELECT c.range_start::timestamp, c.range_end::timestamp FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{interval}' ORDER BY c.range_start", connection))
            await using (var reader = await read.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    chunks.Add((reader.GetDateTime(0), reader.GetDateTime(1)));
                }
            }

            var chunkEnd = chunks.First(c => c.End.AddDays(-2) >= floor).End;
            var retentionEdge = chunkEnd.AddHours(1);
            var clock = RetentionClockAt(retentionEdge);
            Assert.True(chunkEnd <= retentionEdge, $"the chunk must be one the retention can drop; it ends {chunkEnd:O}");

            var dropFrom = chunkEnd.Date.AddDays(-2);
            var dropTo = chunkEnd.Date;
            var openFrom = now.Date.AddDays(-4);
            var openTo = now.Date.AddDays(-2);
            var openChunkEnd = chunks.Last(c => c.Start <= openFrom).End;
            Assert.True(openChunkEnd > retentionEdge && openFrom > chunkEnd, $"the days {openFrom:yyyy-MM-dd} on must sit in a chunk the retention cannot drop; it ends {openChunkEnd:O}");

            /* Change both ranges' corrected daily rows, so a refresh over one is told apart from none. */
            await ExecuteAsync(connection, $"UPDATE {corrected} SET execution_count_sum = execution_count_sum + 1000 WHERE bucket >= '{dropFrom:yyyy-MM-dd HH:mm:ss}'::timestamp AND bucket < '{dropTo:yyyy-MM-dd HH:mm:ss}'::timestamp");
            await ExecuteAsync(connection, $"UPDATE {corrected} SET execution_count_sum = execution_count_sum + 1000 WHERE bucket >= '{openFrom:yyyy-MM-dd HH:mm:ss}'::timestamp AND bucket < '{openTo:yyyy-MM-dd HH:mm:ss}'::timestamp");
            var droppedBefore = await DaysHashAsync(connection, dropFrom, dropTo);
            var openBefore = await DaysHashAsync(connection, openFrom, openTo);
            Assert.True(droppedBefore.Rows >= 2 && openBefore.Rows >= 2, "the corrected daily must hold both ranges");

            var disclosure = new RefreshDisclosure(_ => { });
            var droppable = await RollupBackfill.RepairResultAtAsync(connection, CorrectedDaily, dropFrom, dropTo, disclosure, clock, default);
            Assert.Equal(droppedBefore, await DaysHashAsync(connection, dropFrom, dropTo));
            Assert.True(droppable.Skipped, "a range in a chunk the retention can drop is left out by the floor");

            var open = await RollupBackfill.RepairResultAtAsync(connection, CorrectedDaily, openFrom, openTo, disclosure, clock, default);
            Assert.False(open.Skipped);
            Assert.NotEqual(openBefore, await DaysHashAsync(connection, openFrom, openTo));
        });
    }

    /// <summary>
    /// #10692 round two: the retention guard covers every chunk the retention could drop, not only the oldest. With the job behind, two
    /// chunks are eligible, and a repair over the days of the second one used to run and rebuild them. The second chunk's day is changed
    /// first, so a refresh over it would show. Then the margin: with the clock set so the chunk that holds day now-4 becomes eligible 12
    /// hours later (the retention job can run inside a long repair), the floor is already past it. The one-hour margin was not.
    /// </summary>
    [Fact]
    public async Task AForcedRepair_LeavesTheDaysOfEveryChunkTheRetentionCanDrop_AndOfAChunkEligibleWithinADay()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var interval = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default);
            var corrected = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, CorrectedDaily, default);
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
            var floor = oldestRaw.Date.AddDays(1);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            var chunks = new List<(DateTime Start, DateTime End)>();
            await using (var read = new NpgsqlCommand($@"
SELECT c.range_start::timestamp, c.range_end::timestamp FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{interval}' ORDER BY c.range_start", connection))
            await using (var reader = await read.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    chunks.Add((reader.GetDateTime(0), reader.GetDateTime(1)));
                }
            }

            var oneHourEdge = DateTime.UtcNow - TimescaleSupport.IntervalRetentionSpan + TimeSpan.FromHours(1);
            Assert.True(chunks.Count >= 3, $"the interval hourly must hold several chunks; it holds {chunks.Count}");
            var second = chunks[1];
            Assert.True(second.End <= oneHourEdge, $"the second chunk must be one the retention can drop; it ends {second.End:O}");
            Assert.True(second.Start >= floor, $"the second chunk must start at or above F {floor:O}; it starts {second.Start:O}");
            var from = second.Start;
            var to = second.Start.AddDays(1);
            Assert.True(to <= second.End);

            await ExecuteAsync(connection, $"UPDATE {corrected} SET execution_count_sum = execution_count_sum + 1000 WHERE bucket >= '{from:yyyy-MM-dd HH:mm:ss}'::timestamp AND bucket < '{to:yyyy-MM-dd HH:mm:ss}'::timestamp");
            var before = await DaysHashAsync(connection, from, to);
            Assert.True(before.Rows >= 1, "the corrected daily must hold the day");

            var result = await RollupBackfill.RepairResultAsync(connection, CorrectedDaily, from, to, new RefreshDisclosure(_ => { }), default);
            Assert.True(result.Skipped, "a range in the second chunk the retention can drop is left out by the floor");
            Assert.Equal(before, await DaysHashAsync(connection, from, to));

            /* The margin: the chunk that holds day now-4 is not eligible now, and is eligible within the day the clock is moved to. */
            var openDay = now.Date.AddDays(-4);
            var open = chunks.Last(c => c.Start <= openDay);
            Assert.True(open.End > oneHourEdge && open.Start >= floor, $"the chunk of {openDay:yyyy-MM-dd} must not be eligible now; it ends {open.End:O}");
            var asOf = open.End.AddDays(7).AddHours(-12);
            Assert.True(await ReadFloorAtAsync(connection, openDay, open.End, asOf) >= open.End, "the floor must be past a chunk that is eligible within a day");
        });
    }

    /// <summary>
    /// #11094: the floor at every point of the interval hourly's chunk cycle. Its chunks are ten days wide and sit on the epoch's grid, so
    /// where a chunk end falls against the retention edge (the clock less the retention span, plus the one-day margin) depends on the
    /// date: the floor read F on some dates and the end of a chunk above F on the others, and tests that ran as of the real clock failed
    /// on seven dates in ten. With the clock moved so the edge crosses F and then a whole cycle, every point (a chunk end exactly at the
    /// edge, and an hour either side of it) gives the end of the newest chunk at or below the edge when that end is above F, and F
    /// otherwise. The corrected daily holds every day from F up, so a raised floor is never the "holds no row" case.
    /// </summary>
    [Fact]
    public async Task TheFloor_AtEveryPointOfTheSourceChunkCycle_IsFOrTheEndOfTheNewestChunkTheRetentionCouldDrop()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var floor = now.Date.AddDays(-FloorDaysBack);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            var interval = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default);
            var ends = new List<DateTime>();
            await using (var read = new NpgsqlCommand($@"
SELECT c.range_end::timestamp FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{interval}' ORDER BY c.range_end", connection))
            await using (var reader = await read.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    ends.Add(reader.GetDateTime(0));
                }
            }

            Assert.True(ends.Any(e => e > floor && e <= floor.AddDays(10)), $"a chunk of the interval hourly must end within a cycle above F {floor:O}");
            var raised = 0;
            var clamped = 0;
            var wrong = new List<string>();
            for (var day = 0; day <= 11; day++)
            {
                foreach (var hour in new[] { -1, 0, 1 })
                {
                    var edge = floor.AddDays(day).AddHours(hour);
                    var clock = edge + TimescaleSupport.IntervalRetentionSpan - TimescaleSupport.RetentionEligibleMargin;
                    var expected = ends.Where(e => e > floor && e <= edge).Select(e => (DateTime?)e).Max() ?? floor;
                    var actual = await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, floor, default, utcNow: clock);
                    if (actual != expected)
                    {
                        wrong.Add($"edge {edge:yyyy-MM-dd HH:mm} expected {expected:yyyy-MM-dd HH:mm} read {actual:yyyy-MM-dd HH:mm}");
                    }

                    if (expected > floor)
                    {
                        raised++;
                    }
                    else
                    {
                        clamped++;
                    }
                }
            }

            Assert.True(wrong.Count == 0, "the floor at a point of the chunk cycle: " + string.Join("; ", wrong));
            Assert.True(raised > 0 && clamped > 0, $"the cycle must hold points on both sides of a chunk end; {raised} raised, {clamped} clamped");
        });
    }

    /// <summary>The clock the floor reads run as of (#11094): the instant the source retention's edge (the clock less the retention span,
    /// plus the one-day margin) sits at <paramref name="edge"/>. A chunk of the interval hourly that ends at or below the edge can be
    /// dropped then and none above it can. With the edge at F the clamp is F whatever the date, where the real clock puts a chunk the
    /// retention could drop above F on seven dates in ten.</summary>
    private static DateTime RetentionClockAt(DateTime edge)
        => edge + TimescaleSupport.IntervalRetentionSpan - TimescaleSupport.RetentionEligibleMargin;

    private static Task<DateTime?> ReadFloorAtAsync(NpgsqlConnection connection, DateTime from, DateTime to, DateTime asOf)
        => TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, from, default, utcNow: asOf, toUtc: to);

    /// <summary>
    /// #10692 round two: the dependent-daily chase chains only the days it refreshed. The interval hourly's oldest day starts mid-day and
    /// the interval daily holds it whole, so a refresh of it is skipped by the interval daily's floor. The chase over that day and the next
    /// refreshes the next day only, and its refreshed list and the day-grain daily's chain name no refresh of the skipped day. The
    /// skipped day used to be chained on, and the day-grain daily (whose source holds it whole) refreshed it.
    /// </summary>
    [Fact]
    public async Task TheDependentDailyChase_ChainsOnlyTheDaysItRefreshed_NotADayTheFloorSkipped()
    {
        await RunAsync(async connection =>
        {
            /* Four days of rows, all inside the hourly's retention, so no chunk counts as droppable and the only skip is the partial day. */
            var now = await FillEveryRollupAsync(connection, rawDays: 4);
            var skippedDay = now.Date.AddDays(-3);
            var refreshedDay = skippedDay.AddDays(1);
            await ExecuteAsync(connection, $"DELETE FROM {await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default)} WHERE bucket < '{skippedDay.AddHours(12):yyyy-MM-dd HH:mm:ss}'::timestamp");
            var sourceOldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"))!;
            Assert.True(sourceOldest.Date == skippedDay && sourceOldest > skippedDay, $"the source must start in the middle of {skippedDay:yyyy-MM-dd}; it starts {sourceOldest:O}");

            var logger = new CapturingTestLogger();
            var refreshed = await TimescaleSupport.RefreshDependentDailiesAsync(
                connection, logger, new RefreshDisclosure(_ => { }), TimescaleSupport.QueryStoreStatsIntervalHourlyView,
                new[] { skippedDay, refreshedDay }, default);

            Assert.Contains((TimescaleSupport.QueryStoreStatsIntervalDailyView, refreshedDay), refreshed);
            Assert.Contains((TimescaleSupport.QueryStoreStatsDayGrainDailyView, refreshedDay), refreshed);
            Assert.DoesNotContain((TimescaleSupport.QueryStoreStatsIntervalDailyView, skippedDay), refreshed);
            Assert.DoesNotContain((TimescaleSupport.QueryStoreStatsDayGrainDailyView, skippedDay), refreshed);

            /* The day-grain daily's own guard rejects the skipped day too, so the result alone passes with the old recursion (#10809). What
               only the chase over the days that ran does: no refresh is even attempted on the skipped day for the day-grain daily, so the
               log holds no line about it, while the interval daily's skip is named. */
            var skippedText = skippedDay.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            Assert.Contains(logger.Lines, line => line.Contains(TimescaleSupport.QueryStoreStatsIntervalDailyView, StringComparison.Ordinal)
                && line.Contains(skippedText, StringComparison.Ordinal) && line.Contains("was not refreshed", StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Lines, line => line.Contains(TimescaleSupport.QueryStoreStatsDayGrainDailyView, StringComparison.Ordinal)
                && line.Contains(skippedText, StringComparison.Ordinal));
        });
    }

    /// <summary>#10692: the floor a refresh clamps to once the corrected daily holds rows below the interval hourly's newest chunk the
    /// retention could drop. Those chunks are past the retention age in these stores (their rows run thirty days back and the retention
    /// keeps seven), and every chunk whose range end is within a day of the retention edge counts (#10720 item 6), so the floor is at
    /// least the first midnight at or after the newest such chunk's range end. <paramref name="floor"/> is the floor the rule before
    /// #10692 gave.</summary>
    private static async Task<DateTime> RaisedPastTheDroppableChunkAsync(NpgsqlConnection connection, DateTime floor, DateTime asOf)
    {
        var interval = await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default);
        var cutoff = asOf - TimescaleSupport.IntervalRetentionSpan + TimescaleSupport.RetentionEligibleMargin;
        var chunkEnd = (DateTime)(await ScalarAsync(connection, $@"
SELECT max(c.range_end::timestamp) FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{interval}' AND c.range_end::timestamp <= '{cutoff:yyyy-MM-dd HH:mm:ss.ffffff}'::timestamp"))!;
        var edge = chunkEnd == chunkEnd.Date ? chunkEnd : chunkEnd.Date.AddDays(1);
        return edge > floor ? edge : floor;
    }

    /// <summary>The row count and an md5 of every corrected daily row from <paramref name="from"/> up to <paramref name="to"/>.</summary>
    private static async Task<(long Rows, string Hash)> DaysHashAsync(NpgsqlConnection connection, DateTime from, DateTime to)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT count(*), coalesce(md5(string_agg(f::text, '|' ORDER BY f.bucket, f.server_id, f.database_name, f.module_name, f.query_hash)), '') FROM collect.{CorrectedDaily} AS f WHERE f.bucket >= $1 AND f.bucket < $2",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        read.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await using var reader = await read.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetInt64(0), reader.GetString(1));
    }

    private static async Task AssertRepairLeavesADayTheSourceHoldsInPartAsync(NpgsqlConnection connection, DateTime now, DateTime floor)
    {
        var day = now.Date.AddDays(-5);
        Assert.True(day >= floor, "day D must sit at or above F");

        /* Source retention: raw holds two rows a day, twelve hours apart, so dropping the interval hourly's buckets before D's noon
           leaves D's later row and takes its earlier one. The corrected daily keeps D's whole total. */
        await using (var dropSource = new NpgsqlCommand(
            $"DELETE FROM {await LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, TimescaleSupport.QueryStoreStatsIntervalHourlyView, default)} WHERE bucket < $1", connection))
        {
            dropSource.Parameters.AddWithValue(DateTime.SpecifyKind(day.AddHours(12), DateTimeKind.Unspecified));
            await dropSource.ExecuteNonQueryAsync();
        }

        var sourceOldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsIntervalHourlyView}"))!;
        Assert.True(sourceOldest.Date == day && sourceOldest > day, $"the source must now start in the middle of D {day:yyyy-MM-dd}; it starts {sourceOldest:O}");

        var before = await DayHashAsync(connection, day);
        Assert.True(before.Rows > 0, "the corrected daily must hold D");

        await RollupBackfill.RepairAsync(connection, CorrectedDaily, day, day.AddDays(1), new RefreshDisclosure(_ => { }), default);

        Assert.Equal(before, await DayHashAsync(connection, day));
        Assert.Equal(day.AddDays(1), await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, day, default));
    }

    /// <summary>The row count and an md5 of every corrected daily row of <paramref name="day"/>, in a fixed order.</summary>
    private static async Task<(long Rows, string Hash)> DayHashAsync(NpgsqlConnection connection, DateTime day)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT count(*), coalesce(md5(string_agg(f::text, '|' ORDER BY f.server_id, f.database_name, f.module_name, f.query_hash)), '') FROM collect.{CorrectedDaily} AS f WHERE f.bucket >= $1 AND f.bucket < $2",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
        read.Parameters.AddWithValue(DateTime.SpecifyKind(day.AddDays(1), DateTimeKind.Unspecified));
        await using var reader = await read.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (reader.GetInt64(0), reader.GetString(1));
    }

    /// <summary>The ensure sweep's rebuild of the corrected daily over a frozen store, then the refill passes and the copy's heal
    /// passes the service runs. Returns the slices the refill ran on the corrected daily.</summary>
    private static async Task<List<(DateTime From, DateTime To)>> RebuildTheCorrectedDailyAsync(NpgsqlConnection connection)
    {
        await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{CorrectedDaily} CASCADE");
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
        Assert.Contains(CorrectedDaily, await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, default));

        var slices = new List<(DateTime From, DateTime To)>();
        for (var pass = 1; pass <= MaxPasses; pass++)
        {
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default,
                afterSlice: (view, from, to) =>
                {
                    if (string.Equals(view, CorrectedDaily, StringComparison.Ordinal))
                    {
                        slices.Add((from, to));
                    }
                });
            Assert.Equal(0, summary.Failures);
            if (summary.MarkersLeft == 0)
            {
                break;
            }

            Assert.True(pass < MaxPasses, "the refill still had markers after every pass");
        }

        /* The Periodic pass's heal, after the refill: the legacy daily is empty, so it copies nothing. */
        var outcome = await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, DateTime.UtcNow, default);
        Assert.NotEqual(QueryStoreDailyCopyOutcome.Refused, outcome);
        return slices;
    }

    /// <summary>Raw rows, then every rollup filled from them by the refill the sweep marks (the interval hourly dropped and rebuilt
    /// with the rollups on it), so the interval hourly and the corrected daily hold every day raw holds. The legacy hourly and daily
    /// stay empty, as a frozen store's do after the legacy hourly's CASCADE. Returns the hour-aligned anchor of the rows.</summary>
    private static async Task<DateTime> FillEveryRollupAsync(NpgsqlConnection connection, int rawDays = RawDays)
    {
        var now = LiveClock.AnchoredEndNotAfterNow();
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.{Raw}
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
SELECT
    n, $1::timestamp - (n * INTERVAL '12 hours'), 1, 'SQL01', 'RefillDb', 'dbo.RefillProc', '0xABCD',
    7, 9, 'Regular', 'PRIMARY',
    100000 - n, $1::timestamp - (n * INTERVAL '12 hours'), $1::timestamp - (n * INTERVAL '12 hours'),
    10, 1000, 500, 900, 400
FROM generate_series(1, $2) AS n", connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
            seed.Parameters.AddWithValue(rawDays * 2);
            await seed.ExecuteNonQueryAsync();
        }

        var chain = Chain();
        foreach (var view in RollupBackfill.Targets.Select(t => t.View).Where(chain.Contains).Reverse())
        {
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{view} CASCADE");
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
        for (var pass = 1; pass <= MaxPasses; pass++)
        {
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);
            Assert.Equal(0, summary.Failures);
            if (summary.MarkersLeft == 0)
            {
                return now;
            }
        }

        Assert.Fail("the first fill still had markers after every pass");
        return now;
    }

    /// <summary>The interval hourly and every backfill target whose source chain reaches it.</summary>
    private static HashSet<string> Chain()
    {
        var chain = new HashSet<string>(StringComparer.Ordinal) { TimescaleSupport.QueryStoreStatsIntervalHourlyView };
        foreach (var target in RollupBackfill.Targets)
        {
            var source = target.Source;
            for (var hop = 0; hop < TimescaleSupport.RollupViews.Length; hop++)
            {
                if (chain.Contains(source))
                {
                    chain.Add(target.View);
                    break;
                }

                var current = source;
                var parent = Array.FindIndex(TimescaleSupport.RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
                if (parent < 0)
                {
                    break;
                }

                source = TimescaleSupport.RollupViews[parent].Source;
            }
        }

        return chain;
    }

    /// <summary>The freeze as #10227 leaves a store with a whole copy at <paramref name="floor"/>: the legacy hourly's refresh policy
    /// detached and the copy's marker done.</summary>
    private static async Task FreezeAsync(NpgsqlConnection connection, DateTime floor, DateTime now, bool legacyDailyEmpty = true)
    {
        await ExecuteAsync(connection, TimescaleSupport.RemoveFrozenRollupRefreshPolicySql(LegacyHourly));
        await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, now, default));
        var legacyFirst = await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{TimescaleSupport.QueryStoreStatsDailyView}");
        Assert.True(legacyDailyEmpty ? legacyFirst is null : legacyFirst is not null, "the legacy daily must be " + (legacyDailyEmpty ? "empty" : "intact"));
    }

    /// <summary>Writes the copy's marker over any marker the store holds.</summary>
    private static async Task WriteMarkerAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker)
    {
        await using var copy = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC') "
            + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value",
            connection);
        copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
        copy.Parameters.AddWithValue(marker.Serialize());
        await copy.ExecuteNonQueryAsync();
    }

    /// <summary>Per day before <paramref name="before"/>, the sum of <paramref name="sumColumn"/>.</summary>
    private static async Task<Dictionary<DateTime, long>> DayCountsAsync(
        NpgsqlConnection connection, string relation, string timeColumn, string sumColumn, DateTime before)
    {
        var days = new Dictionary<DateTime, long>();
        await using var read = new NpgsqlCommand(
            $"SELECT date_trunc('day', {timeColumn}), sum({sumColumn})::bigint FROM {relation} WHERE {timeColumn} < $1 GROUP BY 1", connection)
        { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(DateTime.SpecifyKind(before, DateTimeKind.Unspecified));
        await using var reader = await read.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            days[reader.GetDateTime(0)] = reader.GetInt64(1);
        }

        return days;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        var value = await command.ExecuteScalarAsync();
        return value is DBNull ? null : value;
    }

    private static async Task RunAsync(Func<NpgsqlConnection, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10343 rebuilt corrected daily tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync();
            await PgMigrations.MigrateAsync(connection, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!enabled, "The live #10343 rebuilt corrected daily tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, default);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()");

            await body(connection);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
