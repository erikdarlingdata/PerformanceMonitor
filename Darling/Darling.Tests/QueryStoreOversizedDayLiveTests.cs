/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.LegacyQueryStoreHourlyFreezeTests;

namespace Darling.Tests;

/// <summary>
/// #10580: a Query Store corrected daily copy batch of one server's day that outruns the copy's budget cannot be cut into smaller slices,
/// so every hourly pass rolled it back, counted a failure and raised the ERROR on the third. The hourly pass now leaves that day to the
/// long-batch step, which copies it on its own budget under the copy's lock. The budget overrun is simulated through the copy's own
/// beforeCommit hook: it cancels the hourly pass's budget inside the transaction of the third day, the way a DELETE and INSERT that take
/// longer than the budget do.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class QueryStoreOversizedDayLiveTests
{
    /// <summary>The base store has one server, so every day is one server's day. Days 12 and 11 copy, and the third batch (day 10) outruns
    /// the budget in the pass that tries it.</summary>
    private static readonly DateTime BigDay = D0.AddDays(10);

    private static async Task<int> PassAsync(
        NpgsqlConnection connection, CapturingTestLogger log, Func<int> daysDone, Action onCommit, CancellationToken ct, int cancelAfterCommits = 2)
    {
        using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
        /* A clock on which every batch is slow, so the batches stay at the size the test set (#12938 grows quick ones). */
        var now = TimeSpan.Zero;
        await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
            connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct,
            elapsed: () => now += TimeSpan.FromMinutes(1),
            afterBatch: _ => onCommit(),
            beforeCommit: _ =>
            {
                if (daysDone() == cancelAfterCommits)
                {
                    copyBudget.Cancel();
                }
            });
        return await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct);
    }

    private static async Task StartCopyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await SeedDeeperLegacyAsync(connection, ct);
        Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
        await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = 1 }, ct);
    }

    /// <summary>
    /// The pass that outruns the budget on one server's day counts no failure and moves on, the passes after it leave the day alone with
    /// one INFO line and no failure, so the ERROR never comes. The long-batch step copies the day once (a second call the same UTC day
    /// does nothing), the next hourly pass finishes the copy, and the corrected daily holds the legacy daily's rows.
    /// </summary>
    [Fact]
    public Task AOneServerDayLargerThanTheBudget_IsCopiedByTheLongStep_AndTheErrorNeverComes()
        => RunLiveAsync("oversized one-server day", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            var log = new CapturingTestLogger();

            Assert.Equal(0, await PassAsync(connection, log, () => done, () => done++, ct));
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.LongDay);
            Assert.Equal(BigDay.AddDays(1), (await MarkerAsync(connection, ct))!.Low);

            for (var pass = 0; pass < 4; pass++)
            {
                Assert.Equal(0, await PassAsync(connection, log, () => done, () => done++, ct));
            }

            Assert.Contains("leaves 2026-02-12 to the long-batch step", log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("could not run this pass", log.Joined, StringComparison.Ordinal);
            Assert.Equal(BigDay.AddDays(1), (await MarkerAsync(connection, ct))!.Low);

            var longLog = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, longLog, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            Assert.Contains("copied 2026-02-12", longLog.Joined, StringComparison.Ordinal);
            var copied = (await MarkerAsync(connection, ct))!;
            Assert.Null(copied.LongDay);
            Assert.Equal(BigDay, copied.Low);
            Assert.Equal(QueryStoreDailyCopyOutcome.NotDue, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, longLog, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));

            /* One day a batch and 12 batches a pass: the 70 days below day 10 take a few passes, none of them a failure. */
            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                Assert.True(++passes <= 10, "the copy did not become whole in 10 passes");
                using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
                outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct);
                Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            }
            while (outcome != QueryStoreDailyCopyOutcome.Done);

            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(13), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(13), ct));
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
        });

    /// <summary>
    /// While the long-batch step holds the copy's lock, an hourly pass finds the lock held: it answers Busy, counts no failure and logs
    /// nothing at Warning or Error. The step's batch commits once it is released.
    /// </summary>
    [Fact]
    public Task TheHourlyPass_WhileTheLongStepRuns_IsBusy_AndCountsNoFailure()
        => RunLiveAsync("hourly pass while the long step runs", async (connection, connectionString, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.LongDay);

            await using var other = new NpgsqlConnection(connectionString);
            await other.OpenAsync(ct);
            using var inBatch = new ManualResetEventSlim(false);
            using var release = new ManualResetEventSlim(false);
            var longRun = Task.Run(() => TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                other, new CapturingTestLogger(), Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: _ =>
                {
                    inBatch.Set();
                    release.Wait(ct);
                }), ct);
            Assert.True(inBatch.Wait(TimeSpan.FromSeconds(60), ct), "the long step never reached its batch");

            var log = new CapturingTestLogger();
            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Busy, await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
                    connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct));
            }

            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));
            Assert.DoesNotContain("could not run this pass", log.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);

            release.Set();
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await longRun);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.Low);
        });

    /// <summary>
    /// A long day the copy no longer needs is cleared by the long-batch step with no copy: a whole copy whose heal check of today is
    /// stamped (the done shortcut would answer before the day is looked at), with the long day in a day the corrected daily already
    /// holds (5), below the legacy daily's first day (-100) or at the heal's upper edge and above it (20). The step starts no batch,
    /// and the marker owes no long day afterwards, so no pass stops at it and the step does not run it again each UTC day.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(-100)]
    [InlineData(20)]
    public Task ALongDayTheCopyNoLongerNeeds_IsClearedWithNoCopy_ByTheLongStep(int dayOffset)
        => RunLiveAsync($"stale long day {dayOffset}", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var whole = await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(20), ct);
            var done = (await MarkerAsync(connection, ct))!;
            Assert.True(done.IsDone);
            await WriteMarkerAsync(connection, done with { LongDay = D0.AddDays(dayOffset) }, ct);

            var batches = 0;
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: _ => batches++);

            Assert.Equal(0, batches);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
            Assert.Equal(whole, await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(20), ct));
        });

    /// <summary>
    /// The hourly pass clears a long day the copy no longer needs too (a day at or above the low edge of the first copy), and keeps
    /// one it still needs (the next day below the low edge), whether or not it runs a batch.
    /// </summary>
    [Fact]
    public Task AnHourlyPass_ClearsALongDayTheCopyNoLongerNeeds_AndKeepsOneItStillNeeds()
        => RunLiveAsync("hourly pass clears a stale long day", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var started = (await MarkerAsync(connection, ct))!;

            await WriteMarkerAsync(connection, started with { LongDay = started.Low.AddDays(5) }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
            Assert.Equal(started.Low, (await MarkerAsync(connection, ct))!.Low);

            await WriteMarkerAsync(connection, started with { LongDay = started.Low.AddDays(-1) }, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
            Assert.Equal(started.Low.AddDays(-1), (await MarkerAsync(connection, ct))!.LongDay);
        });

    /// <summary>
    /// A long day that sits inside a longer batch (the batch size is not 1: the heal's short day batch outran the budget with the
    /// size left at its default) is a batch of its own. The hourly pass stops at it instead of running it on its own budget again
    /// inside a 30-day batch, and the long-batch step copies that day alone.
    /// </summary>
    [Fact]
    public Task ALongDayInsideALongerBatch_IsLeftToTheLongStep_AndCopiedAlone()
        => RunLiveAsync("long day inside a longer batch", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { BatchDays = TimescaleSupport.QueryStoreDailyCopyBatchDays }, ct);

            using (var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct);
            }

            var left = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, left.LongDay);
            Assert.Equal(BigDay.AddDays(1), left.Low);
            Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));

            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            var copied = (await MarkerAsync(connection, ct))!;
            Assert.Null(copied.LongDay);
            Assert.Equal(BigDay, copied.Low);
        });

    /// <summary>
    /// Service stop: the long-batch step ends on the stopping token inside its batch's transaction. The batch rolls back, the marker
    /// still owes the day, the copy's lock is released, and a later run copies the day.
    /// </summary>
    [Fact]
    public Task TheLongStep_EndsOnTheStoppingToken_RollsBack_AndReleasesTheLock()
        => RunLiveAsync("long step stopped by the stopping token", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.LongDay);

            using var stopping = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var calls = 0;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, stopping.Token, beforeCommit: _ =>
                {
                    calls++;
                    stopping.Cancel();
                }));

            Assert.Equal(1, calls);
            var rolledBack = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, rolledBack.LongDay);
            Assert.Equal(BigDay.AddDays(1), rolledBack.Low);

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            var copied = (await MarkerAsync(connection, ct))!;
            Assert.Null(copied.LongDay);
            Assert.Equal(BigDay, copied.Low);
        });

    /// <summary>
    /// #10649: BigDay holds three servers and the marker is at 4 slices, so the day is cut into one slice per server (a day with fewer
    /// servers than slices gets one range per server). The slices are the pass's third, fourth and fifth commits (days 12 and 11 are the
    /// first two), so a budget cancelled once three commits are done runs out inside the second server's slice.
    /// </summary>
    private static async Task StartThreeServerCopyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await StartCopyAsync(connection, ct);
        for (var server = 1; server <= 2; server++)
        {
            await InsertServerRowAsync(connection, BigDay.AddHours(6).AddMinutes(30), 30_000 + server, ServerId - server, ct);
        }

        await RefreshLegacyAsync(connection, BigDay.AddDays(-1), BigDay.AddDays(2), ct);
        await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { Slices = 4 }, ct);
    }

    /// <summary>The server ids the corrected daily holds on <paramref name="day"/>, lowest first, comma separated.</summary>
    private static async Task<string> CorrectedServersAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT coalesce(string_agg(server_id::text, ',' ORDER BY server_id), '') FROM (SELECT DISTINCT server_id FROM collect.{CorrectedDaily} WHERE bucket = $1) AS s",
            connection);
        read.Parameters.AddWithValue(day);
        return (string)(await read.ExecuteScalarAsync(ct))!;
    }

    private static string Servers(params int[] ids) => string.Join(',', ids);

    /// <summary>
    /// #10649: a several-server day cut into one-server slices whose second slice outruns the budget used to step down to 8 slices,
    /// which cut nothing smaller, and the day was refused on every pass. That slice has one server in its range, so it cannot be cut
    /// smaller: the hourly pass leaves it to the long-batch step, names it in the marker (the long day, and the cursor at its slice)
    /// and counts no failure. The step copies that slice alone, the commit clears the long day, and the next hourly pass finishes
    /// the day with the slice after it and moves the low edge.
    /// </summary>
    [Fact]
    public Task AOneServerSliceOfASeveralServerDay_GoesToTheLongStep()
        => RunLiveAsync("one-server slice of a several-server day", async (connection, ct) =>
        {
            await StartThreeServerCopyAsync(connection, ct);
            var done = 0;
            var log = new CapturingTestLogger();
            Assert.Equal(0, await PassAsync(connection, log, () => done, () => done++, ct, cancelAfterCommits: 3));

            var deferred = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, deferred.LongDay);
            Assert.Equal(BigDay, deferred.SliceDay);
            Assert.Equal(1, deferred.SliceNext);
            Assert.Equal(4, deferred.Slices);
            Assert.Null(deferred.LongDayFailures);
            Assert.Equal(BigDay.AddDays(1), deferred.Low);
            Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
            Assert.Equal(Servers(ServerId - 2), await CorrectedServersAsync(connection, BigDay, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            var stepped = (await MarkerAsync(connection, ct))!;
            Assert.Null(stepped.LongDay);
            Assert.Null(stepped.LongDayFailures);
            Assert.Equal(BigDay, stepped.SliceDay);
            Assert.Equal(2, stepped.SliceNext);
            Assert.Equal(BigDay.AddDays(1), stepped.Low);
            Assert.Equal(Servers(ServerId - 2, ServerId - 1), await CorrectedServersAsync(connection, BigDay, ct));

            done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct, cancelAfterCommits: int.MaxValue));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.LongDay);
            Assert.Null(finished.SliceDay);
            Assert.True(finished.Low <= BigDay);
            Assert.Equal(Servers(ServerId - 2, ServerId - 1, ServerId), await CorrectedServersAsync(connection, BigDay, ct));
            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, BigDay, BigDay.AddDays(1), ct),
                await DailyHashAsync(connection, CorrectedDaily, BigDay, BigDay.AddDays(1), ct));
        });

    /// <summary>
    /// #10649: the first slice of a several-server day is the one that outruns the budget. The deferral names it in the marker even though
    /// no slice of the day has committed yet: the long day is BigDay and the cursor sits at slice 0, so the long-batch step copies slice 0
    /// and not the day's first slice by accident of an absent cursor.
    /// </summary>
    [Fact]
    public Task TheFirstSliceOfASeveralServerDay_WhenItOutrunsTheBudget_IsNamedByTheCursorAtSliceZero()
        => RunLiveAsync("first slice outruns the budget", async (connection, ct) =>
        {
            await StartThreeServerCopyAsync(connection, ct);
            var done = 0;
            var log = new CapturingTestLogger();
            Assert.Equal(0, await PassAsync(connection, log, () => done, () => done++, ct, cancelAfterCommits: 2));

            var deferred = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, deferred.LongDay);
            Assert.Equal(BigDay, deferred.SliceDay);
            Assert.Equal(0, deferred.SliceNext);
            Assert.Null(deferred.LongDayFailures);
            Assert.Equal(BigDay.AddDays(1), deferred.Low);
            Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
            Assert.Equal(string.Empty, await CorrectedServersAsync(connection, BigDay, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            var stepped = (await MarkerAsync(connection, ct))!;
            Assert.Null(stepped.LongDay);
            Assert.Equal(1, stepped.SliceNext);
            Assert.Equal(Servers(ServerId - 2), await CorrectedServersAsync(connection, BigDay, ct));
        });

    /// <summary>
    /// #10649: on a done copy (the heal's path) a long slice's day already holds the rows of the slices before it, so the heal's day
    /// list reads it as present. The marker's cursor names the slice that is still owed, so the long day survives the check that clears
    /// a long day the copy no longer needs, and the long-batch step copies the slice that was left.
    /// </summary>
    [Fact]
    public Task ALongSliceOnADoneCopy_SurvivesTheNeededCheck_AndIsCopiedByTheLongStep()
        => RunLiveAsync("long slice on a done copy", async (connection, ct) =>
        {
            await StartThreeServerCopyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 1000));
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct));
            var whole = await DailyHashAsync(connection, CorrectedDaily, BigDay, BigDay.AddDays(1), ct);
            Assert.Equal(Servers(ServerId - 2, ServerId - 1, ServerId), await CorrectedServersAsync(connection, BigDay, ct));

            // The state a long slice leaves on a done copy: the last server's slice is not copied yet.
            var materialization = (await TimescaleSupport.ResolveMaterializationAsync(connection, CorrectedDaily, ct))!.Value;
            await using (var delete = new NpgsqlCommand($"DELETE FROM \"{materialization.Schema}\".\"{materialization.Name}\" WHERE bucket = $1 AND server_id = $2", connection))
            {
                delete.Parameters.AddWithValue(BigDay);
                delete.Parameters.AddWithValue(ServerId);
                Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
            }

            var marker = (await MarkerAsync(connection, ct))!;
            await WriteMarkerAsync(connection, marker with { LongDay = BigDay, SliceDay = BigDay, SliceNext = 2, SliceMaterialization = marker.HealedMaterialization, Slices = 4, BatchDays = 1 }, ct);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(connection, null, Reached, ct, maxBatches: 0));
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.LongDay);

            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
            Assert.Equal(whole, await DailyHashAsync(connection, CorrectedDaily, BigDay, BigDay.AddDays(1), ct));
        });

    /// <summary>
    /// #10649: a copied long slice leaves the day's attempt unused, so a second heavy slice of the same day runs the same UTC day.
    /// The third server's slice outruns the hourly pass's budget after the second server's slice went through the long-batch step, and
    /// the step copies it on the same day as the first run, which finishes the day.
    /// </summary>
    [Fact]
    public Task ASecondHeavySliceOfTheSameDay_RunsOnTheSameUtcDay()
        => RunLiveAsync("second heavy slice on the same UTC day", async (connection, ct) =>
        {
            await StartThreeServerCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct, cancelAfterCommits: 3));
            Assert.Equal(1, (await MarkerAsync(connection, ct))!.SliceNext);
            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);

            done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct, cancelAfterCommits: 0));
            var second = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, second.LongDay);
            Assert.Equal(2, second.SliceNext);

            Assert.Equal(QueryStoreDailyCopyOutcome.Copying, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct));
            var copied = (await MarkerAsync(connection, ct))!;
            Assert.Null(copied.LongDay);
            Assert.Null(copied.SliceDay);
            Assert.Equal(BigDay, copied.Low);
            Assert.Equal(Servers(ServerId - 2, ServerId - 1, ServerId), await CorrectedServersAsync(connection, BigDay, ct));
        });

    /// <summary>
    /// #10649: at the most slices a slice whose range holds several servers cannot be cut smaller either, because the step-down has no
    /// finer count to go to. BigDay holds 128 servers and the marker is at <see cref="TimescaleSupport.QueryStoreDailyCopyMaxSlices"/>
    /// slices, so each slice holds two servers. The second slice outruns the budget: the hourly pass leaves it to the long-batch step
    /// with the cursor at that slice and counts no failure, where it used to fail the pass and retry the slice on every hourly pass.
    /// </summary>
    [Fact]
    public Task AManyServerSliceAtTheMostSlices_GoesToTheLongStep_AndTheHourlyPassDoesNotFail()
        => RunLiveAsync("many-server slice at the most slices", async (connection, ct) =>
        {
            const int servers = 128;
            await StartCopyAsync(connection, ct);
            for (var server = 1; server < servers; server++)
            {
                await InsertServerRowAsync(connection, BigDay.AddHours(6).AddMinutes(30), 30_000 + server, ServerId - server, ct);
            }

            await RefreshLegacyAsync(connection, BigDay.AddDays(-1), BigDay.AddDays(2), ct);
            await WriteMarkerAsync(connection, (await MarkerAsync(connection, ct))! with { Slices = TimescaleSupport.QueryStoreDailyCopyMaxSlices }, ct);

            var done = 0;
            var log = new CapturingTestLogger();
            Assert.Equal(0, await PassAsync(connection, log, () => done, () => done++, ct, cancelAfterCommits: 3));

            var deferred = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, deferred.LongDay);
            Assert.Equal(BigDay, deferred.SliceDay);
            Assert.Equal(1, deferred.SliceNext);
            Assert.Equal(TimescaleSupport.QueryStoreDailyCopyMaxSlices, deferred.Slices);
            Assert.Null(deferred.LongDayFailures);
            Assert.Equal(BigDay.AddDays(1), deferred.Low);
            Assert.DoesNotContain("passes in a row", log.Joined, StringComparison.Ordinal);
            Assert.Equal(Servers(ServerId - 127, ServerId - 126), await CorrectedServersAsync(connection, BigDay, ct));
        });

    /// <summary>One run of the long-batch step that fails to copy: the budget is spent before the batch starts (<paramref name="budgetCut"/>),
    /// or the batch throws inside its transaction, which the copy answers as a refused pass.</summary>
    private static Task<QueryStoreDailyCopyOutcome> FailingLongRunAsync(
        NpgsqlConnection connection, CapturingTestLogger log, DateTime utcNow, bool budgetCut, CancellationToken ct)
        => TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
            connection, log, utcNow, budgetCut ? TimeSpan.Zero : TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct,
            beforeCommit: budgetCut ? null : _ => throw new InvalidOperationException("simulated batch failure"));

    private static int StepLines(CapturingTestLogger log, string level)
        => log.Lines.Count(l => l.StartsWith(level + ":", StringComparison.Ordinal) && l.Contains("long-batch step", StringComparison.Ordinal));

    /// <summary>
    /// A long day the step can never copy was only ever a daily WARNING: each hourly pass that stops at the day records Copying, which
    /// clears the pass failure count, so the ERROR after QueryStoreDailyCopyAlertAfter never came. The marker now counts the step's own
    /// failed runs (a budget that runs out, a refused batch) on successive UTC days: WARNING until the QueryStoreDailyCopyAlertAfter-th
    /// run, which logs ERROR naming the day and the count.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task FailedLongRuns_LogWarning_UntilTheAlertAfterthRun_ThenError(bool budgetCut)
        => RunLiveAsync($"failed long runs, budget cut {budgetCut}", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            Assert.Equal(BigDay, (await MarkerAsync(connection, ct))!.LongDay);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDayFailures);

            var log = new CapturingTestLogger();
            for (var run = 1; run <= TimescaleSupport.QueryStoreDailyCopyAlertAfter; run++)
            {
                var outcome = await FailingLongRunAsync(connection, log, Reached.AddDays(run), budgetCut, ct);
                Assert.Equal(budgetCut ? QueryStoreDailyCopyOutcome.Copying : QueryStoreDailyCopyOutcome.Refused, outcome);
                var owed = (await MarkerAsync(connection, ct))!;
                Assert.Equal(BigDay, owed.LongDay);
                Assert.Equal(run, owed.LongDayFailures);
                var alert = run >= TimescaleSupport.QueryStoreDailyCopyAlertAfter;
                Assert.Equal(alert ? 1 : 0, StepLines(log, "Error"));
                Assert.Equal(alert ? run - 1 : run, StepLines(log, "Warning"));
            }

            var error = log.Lines.Single(l => l.StartsWith("Error:", StringComparison.Ordinal) && l.Contains("long-batch step", StringComparison.Ordinal));
            Assert.Contains(BigDay.ToString("yyyy-MM-dd"), error, StringComparison.Ordinal);
            Assert.Contains($"{TimescaleSupport.QueryStoreDailyCopyAlertAfter} runs in a row", error, StringComparison.Ordinal);
        });

    /// <summary>
    /// The failed-run count is gone wherever the long day changes: a copy of the day (the step's commit), a clear with no copy (the day
    /// is stale), and an hourly pass whose 1-day batch outruns the budget on another day, which owes that day instead.
    /// </summary>
    [Fact]
    public Task TheFailedRunCount_ResetsWithTheLongDay_OnACopy_AClear_AndANewLongDay()
        => RunLiveAsync("failed run count resets", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var started = (await MarkerAsync(connection, ct))!;

            await WriteMarkerAsync(connection, started with { LongDay = started.Low.AddDays(5), LongDayFailures = 2 }, ct);
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            var cleared = (await MarkerAsync(connection, ct))!;
            Assert.Null(cleared.LongDay);
            Assert.Null(cleared.LongDayFailures);

            var older = started.Low.AddDays(-8);
            await WriteMarkerAsync(connection, started with { LongDay = older, LongDayFailures = 2 }, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            var replaced = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, replaced.LongDay);
            Assert.Null(replaced.LongDayFailures);

            var log = new CapturingTestLogger();
            await FailingLongRunAsync(connection, log, Reached.AddDays(1), budgetCut: true, ct);
            await FailingLongRunAsync(connection, log, Reached.AddDays(2), budgetCut: true, ct);
            Assert.Equal(2, (await MarkerAsync(connection, ct))!.LongDayFailures);
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, log, Reached.AddDays(3), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            var copied = (await MarkerAsync(connection, ct))!;
            Assert.Null(copied.LongDay);
            Assert.Null(copied.LongDayFailures);
            Assert.Equal(BigDay, copied.Low);
            Assert.Equal(0, StepLines(log, "Error"));
        });

    /// <summary>
    /// A long day runs once per UTC day: a second call on the same UTC day answers NotDue and starts no batch, and the next UTC day
    /// runs it again. A step that finds the copy's lock held (Busy) keeps its daily attempt, so the next call the same UTC day runs.
    /// </summary>
    [Fact]
    public Task TheLongStep_RunsADayOncePerUtcDay_RetriesTheNext_AndABusyStepKeepsItsAttempt()
        => RunLiveAsync("long step once per UTC day", async (connection, connectionString, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));

            await using var holder = new NpgsqlConnection(connectionString);
            await holder.OpenAsync(ct);
            await using (var take = new NpgsqlCommand($"SELECT pg_advisory_lock({TimescaleSupport.QueryStoreDailyCopyLockKey})", holder))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            var batches = 0;
            Action<int> failing = _ =>
            {
                batches++;
                throw new InvalidOperationException("simulated batch failure");
            };
            var day = Reached.AddDays(1);
            Assert.Equal(QueryStoreDailyCopyOutcome.Busy, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, day, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: failing));
            Assert.Equal(0, batches);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDayFailures);

            await using (var release = new NpgsqlCommand($"SELECT pg_advisory_unlock({TimescaleSupport.QueryStoreDailyCopyLockKey})", holder))
            {
                await release.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Refused, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, day, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: failing));
            Assert.Equal(1, batches);
            Assert.Equal(1, (await MarkerAsync(connection, ct))!.LongDayFailures);

            Assert.Equal(QueryStoreDailyCopyOutcome.NotDue, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, day.AddHours(5), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: failing));
            Assert.Equal(1, batches);
            Assert.Equal(1, (await MarkerAsync(connection, ct))!.LongDayFailures);

            Assert.Equal(QueryStoreDailyCopyOutcome.Refused, await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, day.AddDays(1), TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: failing));
            Assert.Equal(2, batches);
            Assert.Equal(2, (await MarkerAsync(connection, ct))!.LongDayFailures);
        });

    /// <summary>
    /// During the first copy a legacy day can sit between the low edge and the long day (a backfill after the day was deferred, here
    /// the days above a long day set well below the edge). The long step copies its day but must not move the low edge past the days
    /// it left uncopied: the passes after it make the corrected daily equal the legacy daily over the whole range.
    /// </summary>
    [Fact]
    public Task TheLongStep_DuringTheFirstCopy_DoesNotMoveTheLowEdgePastUncopiedDays()
        => RunLiveAsync("long step leaves the low edge", async (connection, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var started = (await MarkerAsync(connection, ct))!;
            var deferred = started.Low.AddDays(-8);
            await WriteMarkerAsync(connection, started with { LongDay = deferred }, ct);

            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, null, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct);
            var after = (await MarkerAsync(connection, ct))!;
            Assert.Null(after.LongDay);
            Assert.Equal(started.Low, after.Low);

            var passes = 0;
            QueryStoreDailyCopyOutcome outcome;
            do
            {
                Assert.True(++passes <= 10, "the copy did not become whole in 10 passes");
                using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
                outcome = await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(connection, null, Reached, copyBudget, TimeSpan.FromHours(1), ct);
            }
            while (outcome != QueryStoreDailyCopyOutcome.Done);

            Assert.Equal(
                await DailyHashAsync(connection, LegacyDaily, D0.AddDays(-70), D0.AddDays(13), ct),
                await DailyHashAsync(connection, CorrectedDaily, D0.AddDays(-70), D0.AddDays(13), ct));
        });

    /// <summary>
    /// "Copied" is logged only when a batch of the long day itself committed. The pass finishes another day's slice cursor first (an
    /// ordinary batch, which commits), then the long day's own batch fails and the day is cleared from the marker by another writer (a
    /// second service pass reading it as no longer needed). The step reads the marker without the day and must say it copied nothing.
    /// </summary>
    [Fact]
    public Task APassThatFinishesAnotherDaysCursor_ThenClearsTheLongDayWithNoCopy_LogsCopiedNothing()
        => RunLiveAsync("cursor finished then long day cleared", async (connection, connectionString, ct) =>
        {
            await StartCopyAsync(connection, ct);
            var done = 0;
            Assert.Equal(0, await PassAsync(connection, new CapturingTestLogger(), () => done, () => done++, ct));
            var owed = (await MarkerAsync(connection, ct))!;
            Assert.Equal(BigDay, owed.LongDay);
            await WriteMarkerAsync(connection, owed with { Slices = 2, SliceDay = BigDay.AddDays(-1), SliceNext = 0 }, ct);

            await using var other = new NpgsqlConnection(connectionString);
            await other.OpenAsync(ct);
            var log = new CapturingTestLogger();
            var commits = 0;
            await TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync(
                connection, log, Reached, TimescaleSupport.QueryStoreDailyCopyLongBatchBudget, ct, beforeCommit: _ =>
                {
                    if (++commits == 2)
                    {
                        WriteMarkerAsync(other, owed with { LongDay = null }, ct).GetAwaiter().GetResult();
                        throw new InvalidOperationException("simulated batch failure");
                    }
                });

            Assert.Equal(2, commits);
            Assert.Null((await MarkerAsync(connection, ct))!.LongDay);
            Assert.Contains(log.Lines, l => l.Contains("copied nothing", StringComparison.Ordinal));
            Assert.DoesNotContain(log.Lines, l => l.Contains("copied " + BigDay.ToString("yyyy-MM-dd"), StringComparison.Ordinal));
        });
}
