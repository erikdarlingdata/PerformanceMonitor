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
}
