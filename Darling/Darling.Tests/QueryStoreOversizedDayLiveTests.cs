/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    private static async Task<int> PassAsync(NpgsqlConnection connection, CapturingTestLogger log, Func<int> daysDone, Action onCommit, CancellationToken ct)
    {
        using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await TimescaleSupport.RunQueryStoreDailyCopyStepAsync(
            connection, log, Reached, copyBudget, TimeSpan.FromHours(1), ct,
            afterBatch: _ => onCommit(),
            beforeCommit: _ =>
            {
                if (daysDone() == 2)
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
}
