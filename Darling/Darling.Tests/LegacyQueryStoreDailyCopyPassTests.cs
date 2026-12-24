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
/// #10227, split out of <see cref="LegacyQueryStoreHourlyFreezeTests"/> by #10583 so the CI packer can put it on another leg: the
/// legacy daily copy inside the retention pass (its budget, the failed pass and the batch halving), the sweep's policy on a never-
/// frozen store, the floor reads and the done shortcut. The fixed anchor, the store each test arranges and the helpers are the parent
/// class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStoreDailyCopyPassTests
{
    /// <summary>
    /// The copy runs on its own budget inside the pass. Its budget runs out after one batch: the step returns (it does not throw into
    /// the pass), the pass counts as a failed one and keeps the batch at 30 days, since no batch was under way (#12938), the marker stays at batch 1's low edge, and the steps
    /// after the copy run on the same connection in the same pass (the freeze reads NotReached and attaches nothing, the router still
    /// reads the legacy daily alone). With the batch cap already spent a pass runs one 30-day batch and starts no second one, and the
    /// next pass with a whole budget resumes from the marker, finishes and clears the failure count.
    /// </summary>
    [Fact]
    public Task TheCopysBudget_SpentAfterOneBatch_LeavesTheMarkerThere_TheStepsAfterItRun_AndTheNextPassResumes()
        => RunLiveAsync("copy budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var legacyDays = await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct);

            /* The budget runs out once batch 1 has committed: the next batch's start is cancelled and the step catches it. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct, afterBatch: n =>
                    {
                        if (n == 1)
                        {
                            copyBudget.Cancel();
                        }
                    }));
            }

            var mid = await MarkerAsync(connection, ct);
            Assert.Equal(D0.AddDays(-17), mid!.Low);
            Assert.False(mid.IsDone);
            Assert.Equal(30, mid.BatchDays);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(147, (await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct)).Count);

            /* The steps after the copy, on the same connection: the freeze waits and the router reads the legacy daily alone. */
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyDaily, await DeepRouteAsync(connection, ct));

            /* The batch cap already spent: one 30-day batch (days -18 to -47) and no second. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.Zero, ct));
            }

            Assert.Equal(D0.AddDays(-47), (await MarkerAsync(connection, ct))!.Low);
            Assert.Equal(30, (await MarkerAsync(connection, ct))!.BatchDays);

            /* The next pass resumes from the marker and finishes. */
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(legacyDays, await ReadDaysAsync(connection, "collect." + CorrectedDaily + " AS f", D0.AddDays(-70), D0.AddDays(131), ct));
            Assert.Equal(CorrectedDaily, await DeepRouteAsync(connection, ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>
    /// A batch that can never finish inside the copy's budget (a second session holds a lock on the corrected daily's materialization
    /// that the batch's DELETE waits on): every pass's budget cancels the batch, and each such pass counts as a failed pass with the
    /// cause "budget" and halves the marker's batch size (30, 15, 7, 3). The third logs the error. Once the lock is gone the next pass
    /// copies, grows the batch back (#12938), becomes whole and clears the count.
    /// </summary>
    [Fact]
    public Task ABatchThatOutrunsTheBudget_IsAFailedPass_HalvesTheBatch_AndRaisesTheErrorAfterThree()
        => RunLiveAsync("copy budget failure", async (connection, connectionString, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(30, (await MarkerAsync(connection, ct))!.BatchDays);

            await using var holder = new NpgsqlConnection(connectionString);
            await holder.OpenAsync(ct);
            await using var hold = await holder.BeginTransactionAsync(ct);
            await using (var lockMat = new NpgsqlCommand($"LOCK TABLE {await MaterializationAsync(connection, CorrectedDaily, ct)} IN SHARE MODE", holder, hold))
            {
                await lockMat.ExecuteNonQueryAsync(ct);
            }

            var log = new CapturingTestLogger();
            var expected = new[] { 15, 7, 3 };
            for (var pass = 1; pass <= 3; pass++)
            {
                using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
                copyBudget.CancelAfter(TimeSpan.FromSeconds(3));
                Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct));
                Assert.Equal(pass, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
                var marker = await MarkerAsync(connection, ct);
                Assert.Equal(expected[pass - 1], marker!.BatchDays);
                Assert.Equal(D0.AddDays(-17), marker.Low);
            }

            Assert.Contains("failed 3 passes in a row: budget", log.Joined, StringComparison.Ordinal);

            await hold.RollbackAsync(ct);
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, (await MarkerAsync(connection, ct))!.BatchDays);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>#12938: a marker saved at 1 day grows back inside one pass, so a span of more than 40 missing days is whole after it.</summary>
    [Fact]
    public Task AOneDayBatch_GrowsBack_AndTheCopyIsWholeInOnePass()
        => RunLiveAsync("copy grows back", async (connection, ct) =>
        {
            var missing = await SeedAtOneDayAsync(connection, slices: 1, ct);
            Assert.True(missing > 40);

            using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct));

            var marker = await MarkerAsync(connection, ct);
            Assert.True(marker!.IsDone);
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyBatchDays, marker.BatchDays);
        });

    /// <summary>#12938: a batch that took 50 s of a 2 minute budget does not grow, and the pass that stops at its 12 batches says how
    /// many days it moved and how many are left.</summary>
    [Fact]
    public Task ASlowBatch_DoesNotGrow_AndThePassSaysWhatIsLeft()
        => RunLiveAsync("copy slow batch", async (connection, ct) =>
        {
            var missing = await SeedAtOneDayAsync(connection, slices: 1, ct);
            var now = TimeSpan.Zero;
            var log = new CapturingTestLogger();
            using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ => now += TimeSpan.FromSeconds(50),
                elapsed: () => now);

            Assert.Equal(1, (await MarkerAsync(connection, ct))!.BatchDays);
            Assert.Contains("moved 12 days", log.Joined, StringComparison.Ordinal);
            Assert.Contains($"{missing - 12} days left", log.Joined, StringComparison.Ordinal);
        });

    /// <summary>#12938: a batch quick enough for a fresh budget does not grow late in a pass, where the larger one would not fit in
    /// what is left, and no failed pass is counted.</summary>
    [Fact]
    public Task ABatchThatWouldNotFitWhatIsLeft_DoesNotGrow()
        => RunLiveAsync("copy late in pass", async (connection, ct) =>
        {
            await SeedAtOneDayAsync(connection, slices: 1, ct);
            var now = TimeSpan.FromSeconds(100);
            using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ => now += TimeSpan.FromSeconds(10),
                elapsed: () => now);

            Assert.Equal(1, (await MarkerAsync(connection, ct))!.BatchDays);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>#12938: a cut of a batch this pass made larger (1, 2, 4, then 8 days) goes back to the size the pass began with
    /// and counts no failed pass.</summary>
    [Fact]
    public Task ACutOfAGrownBatch_IsNotAFailedPass()
        => RunLiveAsync("copy grown cut", async (connection, ct) =>
        {
            await SeedAtOneDayAsync(connection, slices: 1, ct);
            var batches = 0;
            using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                {
                    if (++batches == 4)
                    {
                        copyBudget.Cancel();
                    }
                });

            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Equal(1, marker.BatchDays);
            Assert.Null(marker.LongDay);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>#12938: the last days cut after the pass made its size larger are halved from the size the pass began with.</summary>
    [Fact]
    public Task ACutShortLastBatch_IsHalvedFromTheStartingSize()
        => RunLiveAsync("copy short last cut", async (connection, ct) =>
        {
            var missing = await SeedAtOneDayAsync(connection, slices: 1, ct);

            /* Two batches of start and 30 days, then a third that holds no more days than start. */
            var start = (missing - TimescaleSupport.QueryStoreDailyCopyBatchDays + 1) / 2;
            Assert.InRange(start, TimescaleSupport.QueryStoreDailyCopyBatchDays / 2, TimescaleSupport.QueryStoreDailyCopyBatchDays - 1);
            await SetBatchAsync(connection, "batch=1", $"batch={start}", ct);
            var batches = 0;
            using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
            await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: _ =>
                {
                    if (++batches == 3)
                    {
                        copyBudget.Cancel();
                    }
                });

            Assert.Equal(start / 2, (await MarkerAsync(connection, ct))!.BatchDays);
            Assert.Equal(1, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>#12938: the slice count goes down after a day that one pass copied whole, and stays while a day is part copied or was begun
    /// by an earlier pass, whose slices this pass did not time.</summary>
    [Fact]
    public Task Slices_GoDownAfterADayCopiedWhole_NotAfterAPartOfOne()
        => RunLiveAsync("copy slices grow back", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            await SetOneDayAsync(connection, slices: 4, ct);

            async Task<QueryStoreDailyCopyMarker> PassAsync(bool oneSlice)
            {
                await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, maxBatches: 1, capSpent: () => oneSlice,
                    growth: new QueryStoreDailyCopyGrowth(() => TimeSpan.Zero, TimeSpan.FromMinutes(2)));
                return (await MarkerAsync(connection, ct))!;
            }

            var part = await PassAsync(oneSlice: true);
            Assert.NotNull(part.SliceDay);
            Assert.Equal(4, part.Slices);

            var rest = await PassAsync(oneSlice: false);
            Assert.Null(rest.SliceDay);
            Assert.Equal(4, rest.Slices);

            Assert.Equal(2, (await PassAsync(oneSlice: false)).Slices);
        });

    /// <summary>#12938: a day whose first slice was slow keeps its slice count, however quick the last slice was.</summary>
    [Fact]
    public Task ASlowFirstSlice_KeepsTheSliceCount()
        => RunLiveAsync("copy uneven slices", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            await SetOneDayAsync(connection, slices: 4, ct);
            var now = TimeSpan.Zero;
            var commits = 0;
            await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, maxBatches: 1, beforeCommit: _ => now += TimeSpan.FromSeconds(commits++ == 0 ? 40 : 1),
                growth: new QueryStoreDailyCopyGrowth(() => now, TimeSpan.FromMinutes(2)));

            Assert.True(commits > 1, "the day was not sliced");
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Null(marker.SliceDay);
            Assert.Equal(4, marker.Slices);
        });

    /// <summary>A marker saved at 1 day with nothing copied below the floor: the number of days that are missing.</summary>
    private static async Task<int> SeedAtOneDayAsync(NpgsqlConnection connection, int slices, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        await SetOneDayAsync(connection, slices, ct);
        return (await ReadDaysAsync(connection, "collect." + LegacyDaily + " AS f", D0.AddDays(-70), D0.AddDays(13), ct)).Count;
    }

    private static async Task SetBatchAsync(NpgsqlConnection connection, string from, string to, CancellationToken ct)
    {
        await using var shape = new NpgsqlCommand(
            "UPDATE collect.collector_state SET state_value = replace(state_value, $2, $3) WHERE server_id = 0 AND collector_name = $1 AND state_key = $4",
            connection);
        shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        shape.Parameters.AddWithValue(from);
        shape.Parameters.AddWithValue(to);
        shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
        Assert.Equal(1, await shape.ExecuteNonQueryAsync(ct));
    }

    private static async Task SetOneDayAsync(NpgsqlConnection connection, int slices, CancellationToken ct)
    {
        Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
        await SetBatchAsync(connection, "batch=30", slices > 1 ? $"batch=1;slices={slices}" : "batch=1", ct);
    }

    /// <summary>The copy's budget keeps a reserve for the steps after it: at most two minutes, never more than the pass has left after the
    /// reserve, and no copy at all under ten seconds.</summary>
    [Fact]
    public void TheCopysBudget_KeepsTheReserve()
    {
        var reserve = TimeSpan.FromMinutes(3);
        Assert.Equal(TimeSpan.FromMinutes(2), TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(5), reserve));
        Assert.Equal(TimeSpan.FromMinutes(1), TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(4), reserve));
        Assert.Equal(TimeSpan.FromSeconds(10), TimescaleSupport.QueryStoreDailyCopyBudgetFor(reserve + TimeSpan.FromSeconds(10), reserve));
        Assert.Null(TimescaleSupport.QueryStoreDailyCopyBudgetFor(reserve + TimeSpan.FromSeconds(9), reserve));
        Assert.Null(TimescaleSupport.QueryStoreDailyCopyBudgetFor(TimeSpan.FromMinutes(1), reserve));
    }

    /// <summary>
    /// A pass with too little left for the copy after the reserve skips it: no marker, no failure counted, one Information line, and the
    /// steps after it run (the freeze reads NotReached and attaches nothing). A pass with its whole budget copies.
    /// </summary>
    [Fact]
    public Task APassWithLittleLeft_SkipsTheCopy_AndTheStepsAfterItRun()
        => RunLiveAsync("copy reserve", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var reserve = TimeSpan.FromMinutes(3);
            var log = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.NotDue, await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, log, Reached, reserve + TimeSpan.FromSeconds(5), reserve, ct));
            Assert.Contains("skips this pass", log.Joined, StringComparison.Ordinal);
            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.RunQueryStoreDailyCopyInPassAsync(
                connection, null, Reached, TimeSpan.FromMinutes(5), reserve, ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
        });

    /// <summary>
    /// On a done copy the heal check runs once a UTC day, or when the corrected daily's materialization or oldest bucket changes. A second
    /// pass the same day with nothing changed checks nothing (its Debug line says so); the next day's pass checks again; a corrected daily
    /// that loses its oldest days is checked and healed on the next pass.
    /// </summary>
    [Fact]
    public Task ADoneCopy_ChecksForHealsOnceADay_UnlessTheCorrectedDailyChanges()
        => RunLiveAsync("done-copy heal gate", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var done = await MarkerAsync(connection, ct);
            Assert.Equal(Reached.Date, done!.HealedDay);
            Assert.NotNull(done.HealedMaterialization);
            Assert.Equal(D0.AddDays(-60), done.HealedFloor);

            const string skipped = "so this pass checks nothing";
            var same = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, same, Reached.AddHours(5), ct));
            Assert.Contains(skipped, same.Joined, StringComparison.Ordinal);

            var nextDay = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, nextDay, Reached.AddDays(1), ct));
            Assert.DoesNotContain(skipped, nextDay.Joined, StringComparison.Ordinal);
            Assert.Equal(Reached.AddDays(1).Date, (await MarkerAsync(connection, ct))!.HealedDay);

            var again = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, again, Reached.AddDays(1), ct));
            Assert.Contains(skipped, again.Joined, StringComparison.Ordinal);

            var copied = await CorrectedHashAsync(connection, D0.AddDays(131), ct);
            await RollAsync(connection, CorrectedDaily, D0.AddDays(-30), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached.AddDays(1), ct));
            Assert.Equal(copied, await CorrectedHashAsync(connection, D0.AddDays(131), ct));
        });

    /// <summary>
    /// A frozen store loses the copy's marker (only an operator can) and its milestone slips: the verdict cannot say whether the legacy
    /// hourly was frozen, so it is Unknown and nothing attaches the legacy hourly's policy.
    /// </summary>
    [Fact]
    public Task AFrozenStore_WithNoMarkerAndASlippedMilestone_IsUnknown_AndAttachesNothing()
        => RunLiveAsync("lost marker latch", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            await using (var lose = new NpgsqlCommand(
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.QueryStoreDailyCopyKey}'", connection))
            {
                Assert.Equal(1, await lose.ExecuteNonQueryAsync(ct));
            }

            await RollAsync(connection, CorrectedHourly, D0.AddDays(40), ct);
            var oldest = (await FloorAsync(connection, CorrectedHourly, ct))!.Value;
            var slipped = oldest + TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromHours(1);
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, slipped, ct));
            Assert.False(TimescaleSupport.AttachesLegacyQueryStoreHourlyPolicy(await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct)));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            /* The corrected hourly emptied too: the freeze latch the first detach wrote still says this store was frozen. */
            await RollAsync(connection, CorrectedHourly, D0.AddDays(400), ct);
            Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A store that was never frozen loses the legacy hourly's refresh policy (a policy add that failed, or an operator who removed it)
    /// while the corrected hourly holds buckets short of the milestone and there is no copy marker. No freeze latch: the verdict is
    /// NotReached and the ensure sweep attaches the policy again.
    /// </summary>
    [Fact]
    public Task ANeverFrozenStore_WhosePolicyWasRemoved_GetsItBackFromTheSweep()
        => RunLiveAsync("never frozen re-attach", async (connection, ct) =>
        {
            var recent = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-2), DateTimeKind.Unspecified);
            await InsertRowAsync(connection, recent.AddHours(6).AddMinutes(30), 1, ct);
            await RefreshCorrectedAsync(connection, recent.AddDays(-1), recent.AddDays(1), ct);
            await RefreshLegacyAsync(connection, recent.AddDays(-1), recent.AddDays(1), ct);
            Assert.NotNull(await FloorAsync(connection, CorrectedHourly, ct));
            Assert.Null(await MarkerAsync(connection, ct));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, LiveClock.Now(), ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A store that was never frozen loses the legacy hourly's refresh policy and then reaches the milestone before any copy. No freeze
    /// latch: the verdict is NotReached (not Frozen), the ensure sweep attaches the policy again, and the copy's first marker is the cut
    /// of a first copy that runs newest first from F, not a done marker for a lost one.
    /// </summary>
    [Fact]
    public Task ANeverFrozenStore_AtTheMilestoneWithNoPolicy_CopiesFromTheStart_AndGetsThePolicyBack()
        => RunLiveAsync("never frozen at milestone", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Null(await MarkerAsync(connection, ct));
            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(await FloorAsync(connection, CorrectedHourly, ct), Reached));
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            var marker = (await MarkerAsync(connection, ct))!;
            Assert.Equal(QueryStoreDailyCopyMarker.Copying, marker.State);
            Assert.True(marker.Low < marker.Floor);
            Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// The freeze latch governs only a store with no whole copy. A detached policy with a done marker is Frozen with or without the latch
    /// row (a store frozen before the latch existed, or one that lost it), at the milestone and with the milestone slipped, and the
    /// ensure sweep attaches nothing.
    /// </summary>
    [Fact]
    public Task ADetachedPolicy_WithADoneMarker_IsFrozenWithoutTheLatch_AndAttachesNothing()
        => RunLiveAsync("done marker no latch", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            await using (var lose = new NpgsqlCommand(
                $"DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{TimescaleSupport.QueryStoreDailyCopyOwner}' AND state_key = '{TimescaleSupport.LegacyQueryStoreFreezeLatchKey}'", connection))
            {
                Assert.Equal(1, await lose.ExecuteNonQueryAsync(ct));
            }

            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct));
            await RollAsync(connection, CorrectedHourly, D0.AddDays(40), ct);
            var slipped = (await FloorAsync(connection, CorrectedHourly, ct))!.Value + TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromHours(1);
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, slipped, ct));
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
        });

    /// <summary>
    /// A heal stopped by maxBatches does not stamp its check. On a done, frozen copy whose corrected daily lost more than one batch of days
    /// below F (days -60 to -21, 40 days against a batch of 30), a pass of one batch heals 30 of them, and a second pass at the same clock
    /// heals the rest instead of reading the check as current.
    /// </summary>
    [Fact]
    public Task APartialHeal_LeavesTheCheckUnstamped_SoTheNextPassTheSameDayHealsTheRest()
        => RunLiveAsync("partial heal stamp", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, ct));
            var whole = await CorrectedHashAsync(connection, D0.AddDays(13), ct);

            await RollAsync(connection, CorrectedDaily, D0.AddDays(-20), ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(D0.AddDays(-50), await FloorAsync(connection, CorrectedDaily, ct));

            var second = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, second, Reached, ct));
            Assert.DoesNotContain("so this pass checks nothing", second.Joined, StringComparison.Ordinal);
            Assert.Equal(D0.AddDays(-60), await FloorAsync(connection, CorrectedDaily, ct));
            Assert.Equal(whole, await CorrectedHashAsync(connection, D0.AddDays(13), ct));

            /* Now the check reached the end of its range and stamped: the next pass the same day checks nothing. */
            var third = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, third, Reached, ct));
            Assert.Contains("so this pass checks nothing", third.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The work after the copy's batches runs on its own budget, not the pass's. The pass that makes the copy whole, on a pass token of its
    /// own and a finish budget that is already spent, returns Done without throwing, keeps the [Low, F) ANALYZE pending in the marker, and
    /// the freeze after it still runs on the pass token. Its batches committed, so the pass is recorded on the short write timeout though
    /// the finish budget is spent, and the failure count clears. The next pass analyzes the pending chunks (the oldest copied chunk gets its
    /// statistics), clears the pending edge and stamps the heal check, and the pass after that takes the done shortcut.
    /// </summary>
    [Fact]
    public Task ACutFinishBudget_LeavesTheAnalyzePending_TheFreezeStillRuns_AndALaterPassFinishesIt()
        => RunLiveAsync("finish budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            await SetFailuresAsync(connection, 2, ct);
            using var pass = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.Zero));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            var cut = (await MarkerAsync(connection, ct))!;
            Assert.True(cut.IsDone);
            Assert.True(cut.Low < cut.Floor);
            Assert.Equal(cut.Low, cut.AnalyzeFrom);
            Assert.Null(cut.HealedDay);
            Assert.False(pass.IsCancellationRequested);
            Assert.Null(await OldestCopiedChunkAnalyzedAsync(connection, cut, ct));
            Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.FreezeLegacyQueryStoreHourlyAsync(connection, null, Reached, pass.Token));
            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));

            var later = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, later, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.DoesNotContain("so this pass checks nothing", later.Joined, StringComparison.Ordinal);
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.NotNull(await OldestCopiedChunkAnalyzedAsync(connection, cut, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, next, Reached, ct));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The done gate's oldest-bucket read plans the oldest chunk alone. On a done copy whose corrected daily spans many chunks, the read
    /// inside a transaction holds a lock on one chunk of the materialization (a min(bucket) over the whole materialization plans, and so
    /// locks, every chunk), and it answers what min(bucket) over every chunk answers, also once the oldest chunk is emptied.
    /// </summary>
    [Fact]
    public Task TheOldestBucketRead_PlansTheOldestChunkAlone_WithTheSameAnswer()
        => RunLiveAsync("oldest chunk read", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            Assert.True(await ChunkCountAsync(connection, mat, ct) > 2);

            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                var oldest = await TimescaleSupport.ReadMaterializationOldestBucketAsync(connection, mat, ct);
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                Assert.Equal(await WholeMinAsync(connection, mat, ct), oldest);
                await tx.RollbackAsync(ct);
            }

            /* The oldest chunk emptied (no product path leaves one for long: the copy deletes and inserts a day in one transaction and
               retention drops whole chunks, so the test deletes its rows itself): the read falls back to every chunk and still agrees. */
            await using (var empty = new NpgsqlCommand(
                $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket < (SELECT range_end::timestamp FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2 ORDER BY range_start LIMIT 1)", connection))
            {
                empty.Parameters.AddWithValue(mat.Schema);
                empty.Parameters.AddWithValue(mat.Name);
                Assert.True(await empty.ExecuteNonQueryAsync(ct) > 0);
            }

            Assert.Equal(await WholeMinAsync(connection, mat, ct), await TimescaleSupport.ReadMaterializationOldestBucketAsync(connection, mat, ct));
            Assert.NotNull(await WholeMinAsync(connection, mat, ct));
        });

    /// <summary>
    /// #10474: the freeze read reads the corrected hourly's oldest bucket only where it decides the verdict. On a store at the milestone,
    /// an attached policy with no marker and with a copy one batch in, and a detached policy with no freeze latch, are NotReached with
    /// no floor read at all. With the latch the floor is read once per call, from the oldest chunk alone (the bounded min), and the store
    /// is Frozen at the milestone and Unknown short of it.
    /// </summary>
    [Fact]
    public Task TheFloorRead_IsSkippedShortOfAWholeCopy_UntilTheLatchIsRead()
        => RunLiveAsync("floor read short of a whole copy", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(await FloorAsync(connection, CorrectedHourly, ct), Reached));
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Null(await MarkerAsync(connection, ct));

            using var floorReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)");
            using var boundedReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)", "WHERE bucket <");
            await AssertControlCountedAsync(connection, floorReads, boundedReads, ct);

            /* Attached, no marker. */
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Attached, the copy one batch in: the state the copy holds for a whole pass or more on a deep store. */
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1));
            Assert.Equal(QueryStoreDailyCopyMarker.Copying, (await MarkerAsync(connection, ct))!.State);
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Detached, no latch. */
            await using (var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{LegacyHourly}')", connection))
            {
                await remove.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0L, await JobCountAsync(connection, LegacyHourly, ct));
            Assert.Equal((0L, 0L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));

            /* Detached, the latch written: the floor decides, read once from the oldest chunk. */
            await WriteLatchAsync(connection, ct);
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Unknown, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct))));
        });

    /// <summary>
    /// #10474: with the policy attached and the copy whole the floor decides the first detach, so the freeze read reads it once per call,
    /// from the oldest chunk alone (the bounded min), and the store is Frozen at the milestone and NotReached short of it.
    /// </summary>
    [Fact]
    public Task TheFloorRead_RunsOnceFromTheOldestChunk_WhenTheCopyIsWholeAndThePolicyAttached()
        => RunLiveAsync("floor read on a whole copy", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            Assert.True((await MarkerAsync(connection, ct))!.IsDone);
            Assert.Equal(1L, await JobCountAsync(connection, LegacyHourly, ct));

            using var floorReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)");
            using var boundedReads = new NpgsqlCommandCounter(connection.Database, "min(bucket)", "WHERE bucket <");
            await AssertControlCountedAsync(connection, floorReads, boundedReads, ct);

            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.Frozen, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, Reached, ct))));
            Assert.Equal((1L, 1L), await FloorReadsDuringAsync(floorReads, boundedReads,
                async () => Assert.Equal(LegacyQueryStoreFreeze.NotReached, await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, NotReached, ct))));
        });

    /// <summary>
    /// #10474: on a compressed corrected hourly the floor read answers what min(bucket) over the view answers, and plans one chunk of the
    /// materialization (a min(bucket) over the view plans, and so locks, every chunk): with every chunk compressed, with the oldest chunk
    /// holding no row, with every chunk empty and with no chunk at all.
    /// </summary>
    [Fact]
    public Task TheCorrectedHourlyFloorRead_OnACompressedView_AnswersWhatMinBucketAnswers()
        => RunLiveAsync("corrected hourly floor read", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedHourly, ct))!.Value;
            var chunks = await ChunkCountAsync(connection, mat, ct);
            Assert.True(chunks > 2);
            if (await ScalarStringAsync(connection, $"SELECT compression_enabled::text FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{CorrectedHourly}'", ct) != "true")
            {
                await ExecAsync(connection, $"ALTER MATERIALIZED VIEW collect.{CorrectedHourly} SET (timescaledb.compress = true)", ct);
            }

            await ExecAsync(connection, $"SELECT count(compress_chunk(c, true)) FROM show_chunks('collect.{CorrectedHourly}') AS c", ct);
            Assert.Equal(chunks, await ScalarLongAsync(connection,
                $"SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' AND is_compressed", ct));
            var materializedOnly = await ScalarStringAsync(connection,
                $"SELECT materialized_only::text FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{CorrectedHourly}'", ct) == "true";

            /* Every chunk compressed: the oldest bucket, from one chunk. */
            var viewFloor = await FloorAsync(connection, CorrectedHourly, ct);
            Assert.NotNull(viewFloor);
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                var oldest = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                Assert.Equal(viewFloor, oldest);
                await tx.RollbackAsync(ct);
            }

            /* The oldest chunk holds no row: the read falls through to the chunks above it. */
            var oldestChunk = (await ScalarStringAsync(connection,
                $"SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' ORDER BY range_start LIMIT 1", ct))!;
            await ExecAsync(connection, $"SELECT decompress_chunk('{oldestChunk}')", ct);
            Assert.True(await ScalarLongAsync(connection, $"WITH gone AS (DELETE FROM {oldestChunk} RETURNING 1) SELECT count(*) FROM gone", ct) > 0);
            Assert.Equal(chunks, await ChunkCountAsync(connection, mat, ct));
            var above = await FloorAsync(connection, CorrectedHourly, ct);
            Assert.NotNull(above);
            Assert.True(above > viewFloor);
            Assert.Equal(above, await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct));

            /* Every chunk empty. */
            await ExecAsync(connection, $"SELECT count(decompress_chunk(c, true)) FROM show_chunks('collect.{CorrectedHourly}') AS c", ct);
            Assert.Equal(0L, await ScalarLongAsync(connection,
                $"SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = '{mat.Schema}' AND hypertable_name = '{mat.Name}' AND is_compressed", ct));
            await ExecAsync(connection, $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\"", ct);
            Assert.Equal(chunks, await ChunkCountAsync(connection, mat, ct));
            var emptied = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
            Assert.Equal(await FloorAsync(connection, CorrectedHourly, ct), emptied);
            if (materializedOnly)
            {
                Assert.Null(emptied);
            }

            /* No chunk at all. */
            await ExecAsync(connection, $"SELECT drop_chunks('collect.{CorrectedHourly}', older_than => '3000-01-01'::timestamp)", ct);
            Assert.Equal(0L, await ChunkCountAsync(connection, mat, ct));
            var none = await TimescaleSupport.ReadCorrectedHourlyOldestBucketAsync(connection, ct);
            Assert.Equal(await FloorAsync(connection, CorrectedHourly, ct), none);
            if (materializedOnly)
            {
                Assert.Null(none);
            }
        });

    /// <summary>
    /// The done shortcut runs five statements (the extension, the legacy pair, the marker, the catalog row and the oldest-bucket check),
    /// and its oldest-bucket check plans one chunk. A bucket below the stamped one the same UTC day is still seen: the next pass checks
    /// again and stamps the new oldest bucket, and the pass after it takes the shortcut.
    /// </summary>
    [Fact]
    public Task TheDoneShortcut_RunsFiveStatements_AndAnOlderBucketTheSameDayIsStillChecked()
        => RunLiveAsync("done shortcut statements", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            Assert.Equal(await WholeMinAsync(connection, mat, ct), stamped.HealedFloor);
            const string skipped = "so this pass checks nothing";

            using (var counter = new NpgsqlCommandCounter(connection.Database))
            {
                await using (var control = new NpgsqlCommand("SELECT 1", connection))
                {
                    await control.ExecuteScalarAsync(ct);
                }

                Assert.Equal(1L, counter.Count);
                var shortcut = new CapturingTestLogger();
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, shortcut, Reached.AddHours(5), ct));
                Assert.Contains(skipped, shortcut.Joined, StringComparison.Ordinal);
                Assert.Equal(6L, counter.Count);
            }

            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                Assert.True(await TimescaleSupport.MaterializationOldestBucketIsAsync(connection, mat, stamped.HealedFloor, ct));
                Assert.Equal(1L, await ChunkLocksHeldAsync(connection, mat, ct));
                await tx.RollbackAsync(ct);
            }

            /* One row a day below the stamped oldest bucket, the same UTC day: the next pass checks and stamps it. */
            var older = stamped.HealedFloor!.Value.AddDays(-1);
            await using (var copy = new NpgsqlCommand(string.Create(CultureInfo.InvariantCulture,
                $"CREATE TEMP TABLE r18_older AS SELECT * FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket = '{stamped.HealedFloor:yyyy-MM-dd}'::timestamp LIMIT 1; "
                + $"UPDATE r18_older SET bucket = '{older:yyyy-MM-dd}'::timestamp; INSERT INTO \"{mat.Schema}\".\"{mat.Name}\" SELECT * FROM r18_older"), connection))
            {
                await copy.ExecuteNonQueryAsync(ct);
            }

            Assert.False(await TimescaleSupport.MaterializationOldestBucketIsAsync(connection, mat, stamped.HealedFloor, ct));
            var moved = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, moved, Reached.AddHours(6), ct));
            Assert.DoesNotContain(skipped, moved.Joined, StringComparison.Ordinal);
            Assert.Equal(older, (await MarkerAsync(connection, ct))!.HealedFloor);

            var after = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, after, Reached.AddHours(7), ct));
            Assert.Contains(skipped, after.Joined, StringComparison.Ordinal);
        });

    /// <summary>
    /// The done gate sees an oldest bucket that moves up under the same materialization on the same UTC day: the stamped oldest day's
    /// rows are deleted from the materialization, so no row is left at the stamped bucket, and the next pass that day runs the whole
    /// check, heals the day from the legacy daily and stamps it again.
    /// </summary>
    [Fact]
    public Task TheDoneShortcut_SeesTheOldestBucketMoveUpTheSameDay()
        => RunLiveAsync("done shortcut oldest bucket moved up", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var stamped = (await MarkerAsync(connection, ct))!;
            var mat = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            var oldest = stamped.HealedFloor!.Value;
            await using (var delete = new NpgsqlCommand(string.Create(CultureInfo.InvariantCulture,
                $"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket = '{oldest:yyyy-MM-dd HH:mm:ss}'::timestamp"), connection))
            {
                Assert.True(await delete.ExecuteNonQueryAsync(ct) > 0);
            }

            Assert.NotEqual(oldest, await WholeMinAsync(connection, mat, ct));
            var moved = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Healed, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, moved, Reached.AddHours(5), ct));
            Assert.DoesNotContain("so this pass checks nothing", moved.Joined, StringComparison.Ordinal);
            Assert.Equal(oldest, await WholeMinAsync(connection, mat, ct));
            var again = (await MarkerAsync(connection, ct))!;
            Assert.Equal(oldest, again.HealedFloor);
            Assert.Equal(Reached.Date, again.HealedDay);
        });

    /// <summary>
    /// #10560: a budget too short for one day of rows (it runs out inside any batch that inserts more than 2 rows, before the commit)
    /// halves the batch to 1 day and then doubles the slice count, so the copy still moves forward a server range at a time and becomes
    /// whole. Each pass that runs out is a failed pass that leaves the corrected daily below F as it was (the batch rolled back whole).
    /// The error is logged from the third such pass and never again once a pass commits a slice, and the failure count is 0 at the end.
    /// The sliced copy below F holds exactly the legacy daily's rows, which is what a whole-day copy writes.
    /// </summary>
    [Fact]
    public Task ADayLargerThanTheBudget_IsCopiedInServerSlices_AndTheCopyBecomesWhole()
        => RunLiveAsync("copy slices", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            var floor = D0.AddDays(13);
            var legacyBelow = await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), floor, ct);
            Assert.Equal(25L, legacyBelow.Rows);

            var errorsSeen = false;
            var committedOnce = false;
            var slicedSeen = false;
            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                passes++;
                Assert.True(passes <= 20, "the copy did not become whole in 20 passes");
                var before = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct);
                var failuresBefore = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                var log = new CapturingTestLogger();
                using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                        connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct, beforeCommit: rows =>
                        {
                            if (rows > 2)
                            {
                                copyBudget.Cancel();
                            }
                        });
                }

                var failures = await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
                slicedSeen |= (await MarkerAsync(connection, ct))!.Slices > 1;
                if (failures > failuresBefore)
                {
                    Assert.False(committedOnce, "a pass ran out of the budget after the slices fit");
                    Assert.Equal(before, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
                    errorsSeen |= log.Joined.Contains("failed 3 passes in a row: budget", StringComparison.Ordinal);
                }
                else
                {
                    committedOnce = true;
                    Assert.Equal(0, failures);
                    Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
                }
            }
            while (outcome != QueryStoreDailyCopyOutcome.Done);

            Assert.True(errorsSeen, "the error was not logged while the batch outran the budget");
            Assert.True(committedOnce);
            var marker = await MarkerAsync(connection, ct);
            Assert.True(marker!.IsDone);
            Assert.Equal(1, marker.BatchDays);
            Assert.True(slicedSeen, "the day was never sliced");
            Assert.Null(marker.SliceDay);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.Equal(legacyBelow, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
        });

    /// <summary>
    /// #10560: the same span copied in whole days and in server slices gives the same rows: below F both hold exactly the legacy
    /// daily's rows, the partial first day included. The marker is set to the batch shape before the first batch.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(64)]
    public Task SlicedAndWholeDayCopies_WriteTheSameRows(int slices)
        => RunLiveAsync("copy slices equal whole days", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            var floor = D0.AddDays(13);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
            await using (var shape = new NpgsqlCommand(
                "UPDATE collect.collector_state SET state_value = replace(state_value, 'batch=30', 'batch=1') || $2 WHERE server_id = 0 AND collector_name = $1 AND state_key = $3",
                connection))
            {
                shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
                shape.Parameters.AddWithValue(slices > 1 ? $";slices={slices}" : string.Empty);
                shape.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
                Assert.Equal(1, await shape.ExecuteNonQueryAsync(ct));
            }

            Assert.Equal(slices, (await MarkerAsync(connection, ct))!.Slices);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(slices, (await MarkerAsync(connection, ct))!.Slices);
            Assert.Equal(await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), floor, ct), await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), floor, ct));
        });
}
