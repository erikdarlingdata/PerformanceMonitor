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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.LegacyQueryStoreHourlyFreezeTests;

namespace Darling.Tests;

/// <summary>
/// #10560, split out of <see cref="LegacyQueryStoreHourlyFreezeTests"/> by #10583 so the CI packer can put it on another leg: the heal's
/// and the copy's slice cursor on a store whose legacy daily holds days below the corrected daily's floor, and how a budget that runs out
/// inside the heal cut counts its batches. The fixed anchor, the store each test arranges and the shared helpers are the parent class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStoreHealSliceTests
{
    /// <summary>
    /// #10560: a heal's slice cursor is bound to the materialization its slices went into. Day 10 (6 servers) is gone from a whole copy
    /// whose marker cuts a day in 2 slices. A pass whose cap is spent after its first commit writes slice 0 of day 10 and keeps the
    /// cursor. The corrected daily is then dropped and built again, so its new materialization holds none of day 10. The next pass
    /// starts day 10 again at slice 0, so day 10 equals the legacy day.
    /// </summary>
    [Fact]
    public Task ASliceCursor_OfACorrectedDailyRebuiltSince_StartsItsDayAgainAtSliceZero()
        => RunLiveAsync("heal slice cursor rebuilt", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day10 = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day10, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            var held = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day10, held.SliceDay);
            Assert.Equal(1, held.SliceNext);
            Assert.NotNull(held.SliceMaterialization);

            var first = await MaterializationAsync(connection, CorrectedDaily, ct);
            await ExecAsync(connection, $"DROP MATERIALIZED VIEW collect.{CorrectedDaily} CASCADE", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.NotEqual(first, await MaterializationAsync(connection, CorrectedDaily, ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day10, day10.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: the frozen store of <see cref="ABoundaryRewriteACutOwes_IsDoneByTheNextPass_WhenTheBudgetStopsItsCommit"/> with day 15
    /// prepared by <paramref name="servers"/> more servers at 06:30, so the day is cut into slices. The source and the raw table lose
    /// their rows below day 15 05:00, so the heal reaches up to day 16 and its cut changes day 15 (the 02:30 interval is gone). Day 14 is
    /// gone from the corrected daily, so the heal cuts, and the marker cuts a day in 2 slices. A pass whose cap is spent after its first
    /// commit writes slice 0 of the owed day 15 and keeps the cursor.
    /// </summary>
    private static async Task HoldOwedDay15AtSliceOneAsync(NpgsqlConnection connection, int servers, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        var day15 = D0.AddDays(15);
        await InsertRowAsync(connection, day15.AddHours(2).AddMinutes(30), 30_015, ct);
        for (var server = 1; server <= servers; server++)
        {
            await InsertServerRowAsync(connection, day15.AddHours(6).AddMinutes(30), 30_100 + server, ServerId - server, ct);
        }

        await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
        Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
        await DropSourceBelowAsync(connection, day15.AddHours(5), ct);
        await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
        await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

        /* The cap is spent from the first commit on: a cap spent earlier stops the check before the cut (#12895). */
        var committed = false;
        Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
            connection, null, Reached.AddDays(1), ct, capSpent: () => committed, beforeCommit: _ => committed = true));
        var held = (await MarkerAsync(connection, ct))!;
        Assert.Equal(day15, held.SliceDay);
        Assert.Equal(1, held.SliceNext);
        Assert.Equal(day15, held.BoundaryRewrite);
        Assert.Equal(servers + 1L, (await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct)).Rows);
    }

    /// <summary>
    /// #10560: a heal cut that changes a day whose slices are under way starts that day again at slice 0. Day 15 (6 servers) is owed
    /// and held at slice 1 (<see cref="HoldOwedDay15AtSliceOneAsync"/>), and days 12 to 14 are still missing. The source and the raw
    /// table then lose day 15 too, so the heal reaches up to day 17, day 16 is the boundary day, and the next pass's cut empties day 15,
    /// slice 0's rows included. The pass writes day 15 from slice 0, so day 15 equals the legacy day for every server.
    /// </summary>
    [Fact]
    public Task AHealCut_ThatChangesADayWhoseSlicesAreUnderWay_StartsItAgainAtSliceZero()
        => RunLiveAsync("heal cut over a held slice day", async (connection, ct) =>
        {
            await HoldOwedDay15AtSliceOneAsync(connection, servers: 5, ct);
            var day15 = D0.AddDays(15);
            await DropSourceBelowAsync(connection, D0.AddDays(16).AddHours(5), ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1000));
            var legacy15 = await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct);
            Assert.Equal(6L, legacy15.Rows);
            Assert.Equal(legacy15, await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Null(marker.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: an owed day finished from its slice cursor is not rewritten again in the same pass. Day 15 (2 servers) is owed and held
    /// at slice 1 (<see cref="HoldOwedDay15AtSliceOneAsync"/>), and days 12 to 14 are still missing. A pass of two batches writes
    /// slice 1 of day 15, which finishes it, and then heals day 14: two commits, and day 14 equals the legacy day.
    /// </summary>
    [Fact]
    public Task AnOwedDayFinishedFromItsSliceCursor_IsNotRewrittenAgainInTheSamePass()
        => RunLiveAsync("owed day finished from the cursor", async (connection, ct) =>
        {
            await HoldOwedDay15AtSliceOneAsync(connection, servers: 1, ct);
            var day14 = D0.AddDays(14);
            var day15 = D0.AddDays(15);

            var commits = 0;
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached.AddDays(1), ct, maxBatches: 2, beforeCommit: _ => commits++));
            Assert.Equal(2, commits);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day15, day15.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day15, day15.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day14, day14.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day14, day14.AddDays(1), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Null(marker.BoundaryRewrite);
        });

    /// <summary>
    /// #10560: the heal's slice cursor carries a day across passes, and a day's slices count as one batch of the pass. Days 10 and 11
    /// (6 servers each) are gone from a whole copy whose marker cuts a day in 2 slices. A pass of one batch writes day 11 whole, both
    /// slices, and leaves day 10. A pass whose cap is spent after its first commit writes slice 0 of day 10 and keeps the cursor, and
    /// the next pass resumes at slice 1, though day 10 then holds rows and the heal's day list would not name it again.
    /// </summary>
    [Fact]
    public Task TheHealsSliceCursor_CarriesADayAcrossPasses_AndADaysSlicesAreOneBatch()
        => RunLiveAsync("heal slice cursor", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day10 = D0.AddDays(10);
            var day11 = D0.AddDays(11);
            await DropCorrectedDayAsync(connection, day10, ct);
            await DropCorrectedDayAsync(connection, day11, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 1));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day11, day11.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day11, day11.AddDays(1), ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day10, day10.AddDays(1), ct)).Rows);
            var held = (await MarkerAsync(connection, ct))!;
            Assert.Equal(day10, held.SliceDay);
            Assert.Equal(1, held.SliceNext);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(13), ct), await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(13), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: a heal day cut in slices is finished after the slice count steps up inside it. Day 10 (6 servers) is gone from a whole
    /// copy whose marker cuts a day in 2 slices. Slice 0 commits and slice 1 runs out of the budget, so the count doubles to 4 and the
    /// marker keeps day 10 under way at slice 0 of the new count. The next pass writes day 10 whole.
    /// </summary>
    [Fact]
    public Task AHealDayCutInSlices_IsFinished_AfterTheSliceCountStepsUpInsideIt()
        => RunLiveAsync("heal slice step-down", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            var calls = 0;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                    {
                        if (++calls == 2)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            Assert.Equal(2, calls);
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct)).Rows);
            var stepped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(4, stepped.Slices);
            Assert.Equal(day, stepped.SliceDay);
            Assert.Equal(0, stepped.SliceNext);

            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day, day.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct));
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });

    /// <summary>
    /// #10560: a heal under a budget too short for one day still completes, and its error stops. Day 10 (6 servers) is gone from a
    /// whole copy at the default batch size, and the budget runs out inside any batch that writes more than one row. The one-day batch
    /// goes straight to 2 slices rather than halving 30 days down to 1 first, then to 4 and 8 (one server a slice). The error names
    /// the heal from the third failed pass, the fourth pass writes day 10 whole, and after it the failure count is 0 with no error.
    /// </summary>
    [Fact]
    public Task AHealUnderABudgetTooShortForADay_Completes_AndItsErrorStops()
        => RunLiveAsync("heal under a short budget", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, (await MarkerAsync(connection, ct))!.BatchDays);
            var day = D0.AddDays(10);
            await DropCorrectedDayAsync(connection, day, ct);

            const string HealError = "The heal of the whole Query Store corrected daily copy (#10227) has failed 3 passes in a row: budget";
            var errorAt = 0;
            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                passes++;
                Assert.True(passes <= 10, "the heal did not complete in 10 passes");
                var log = new CapturingTestLogger();
                using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                        connection, log, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: rows =>
                        {
                            if (rows > 1)
                            {
                                copyBudget.Cancel();
                            }
                        });
                }

                if (passes == 1)
                {
                    var first = (await MarkerAsync(connection, ct))!;
                    Assert.Equal(1, first.BatchDays);
                    Assert.Equal(2, first.Slices);
                }

                var failures = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                if (outcome == QueryStoreDailyCopyOutcome.Copying)
                {
                    Assert.Equal(passes, failures);
                    errorAt = errorAt == 0 && log.Joined.Contains(HealError, StringComparison.Ordinal) ? passes : errorAt;
                }
                else
                {
                    Assert.Equal(0, failures);
                    Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
                }
            }
            while (outcome == QueryStoreDailyCopyOutcome.Copying);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, outcome);
            Assert.Equal(3, errorAt);
            Assert.Equal(4, passes);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day, day.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day, day.AddDays(1), ct));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Equal(Reached.AddDays(1).Date, marker.HealedDay);
        });

    /// <summary>
    /// #10560: a slice cursor outside the heal's range is cleared once the heal reaches the end of its range, so the done shortcut
    /// (which needs no day under way) fires again. The cursor names day 14 of a whole copy whose heal reaches up to F (day 13), as a
    /// cursor left behind when the heal's upper edge moved down past it.
    /// </summary>
    [Fact]
    public Task ASliceCursorOutsideTheHealsRange_IsClearedWithTheHealStamp()
        => RunLiveAsync("stale slice cursor", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Equal(D0.AddDays(13), marker.Floor);
            await WriteMarkerAsync(connection, marker with { BatchDays = 1, Slices = 2, SliceDay = D0.AddDays(14), SliceNext = 1 }, ct);
            Assert.Equal(D0.AddDays(14), (await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(Reached.AddDays(1).Date, stamped.HealedDay);
            Assert.Null(stamped.SliceDay);
            Assert.Equal(0, stamped.SliceNext);
        });

    /// <summary>
    /// #10560: a budget that runs out with no batch under way leaves a 1-day marker as it is. On a frozen store whose corrected daily
    /// lost day 14, the heal cuts before its batches, and a second session holds a lock on the corrected daily's materialization that
    /// the cut's refresh waits on. The budget is cancelled once the copy's session waits for that lock. The pass is a failed pass, the
    /// marker keeps 1 day in 2 slices (more slices cannot make the cut shorter), and its line says no batch rolled back. Once the lock
    /// is gone the next pass heals with the same slice count and clears the failure count.
    /// </summary>
    [Fact]
    public Task ABudgetThatRunsOutInTheHealCut_KeepsTheSliceCount_AndSaysNoBatchRolledBack()
        => RunLiveAsync("budget out in the heal cut", async (connection, connectionString, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await InsertRowAsync(connection, D0.AddDays(15).AddHours(2).AddMinutes(30), 30_015, ct);
            await RefreshLegacyAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            await RefreshCorrectedAsync(connection, D0.AddDays(14), D0.AddDays(16), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            var cutoff = D0.AddDays(15).AddHours(5);
            await using (var dropRaw = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE collection_time < $1", connection))
            {
                dropRaw.Parameters.AddWithValue(cutoff);
                await dropRaw.ExecuteNonQueryAsync(ct);
            }

            await using (var dropSource = new NpgsqlCommand($"DELETE FROM {await MaterializationAsync(connection, IntervalHourly, ct)} WHERE bucket < $1", connection))
            {
                dropSource.Parameters.AddWithValue(cutoff);
                Assert.True(await dropSource.ExecuteNonQueryAsync(ct) > 0);
            }

            await DropCorrectedDayAsync(connection, D0.AddDays(14), ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            await using var holder = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var pid = connection.ProcessID;
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                var run = TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, log, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct);
                Assert.True(await WaitUntilWaitsForALockAsync(connectionString, pid, run, ct), "the heal's cut never waited for the held lock");
                copyBudget.Cancel();
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await run);
            }

            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            var kept = (await MarkerAsync(connection, ct))!;
            Assert.Equal(1, kept.BatchDays);
            Assert.Equal(2, kept.Slices);
            Assert.Null(kept.SliceDay);
            Assert.Contains("with no batch under way, so no batch rolled back; the next batch takes 1 day in 2 slices", log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("the batch under way rolled back", log.Joined, StringComparison.Ordinal);

            await hold.RollbackAsync(ct);
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached.AddDays(1), copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(1, (await MarkerAsync(connection, ct))!.Slices); // #12938: back down once the day is done
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(16), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(16), ct));
        });

    /// <summary>
    /// #10560: a day whose slices are spread across passes counts once against the pass's batches. Days 9, 10 and 11 (6 servers each)
    /// are gone from a whole copy whose marker cuts a day in 2 slices. A pass whose cap is spent after its first commit writes slice 0 of
    /// day 11. A pass of 2 batches then writes slice 1 of day 11 (its one count) and both slices of day 10, and leaves day 9 empty.
    /// Counting each slice would stop it with day 10 in part, and not counting the resumed day would let it write day 9 too.
    /// </summary>
    [Fact]
    public Task ADaySlicedAcrossPasses_CountsOnceAgainstThePassesBatches()
        => RunLiveAsync("sliced day across passes", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            var day9 = D0.AddDays(9);
            var day10 = D0.AddDays(10);
            var day11 = D0.AddDays(11);
            await DropCorrectedDayAsync(connection, day9, ct);
            await DropCorrectedDayAsync(connection, day10, ct);
            await DropCorrectedDayAsync(connection, day11, ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1, Slices = 2 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, capSpent: () => true));
            Assert.Equal(3L, (await DailyHashAsync(connection, CorrectedDaily, day11, day11.AddDays(1), ct)).Rows);
            Assert.Equal(day11, (await MarkerAsync(connection, ct))!.SliceDay);

            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct, maxBatches: 2));
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, day10, day11.AddDays(1), ct), await DailyHashAsync(connection, CorrectedDaily, day10, day11.AddDays(1), ct));
            Assert.Equal(0L, (await DailyHashAsync(connection, CorrectedDaily, day9, day9.AddDays(1), ct)).Rows);
            Assert.Null((await MarkerAsync(connection, ct))!.SliceDay);
        });
}
