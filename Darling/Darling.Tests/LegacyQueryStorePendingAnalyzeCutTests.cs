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
/// pending ANALYZE of the copied chunks, cut once or twice in a chunk by a held lock, a lock timeout, and no finish budget. A held
/// chunk makes each cut wait out the copy's 30 s lock timeout, which is most of the time these tests take. The fixed anchor, the store
/// each test arranges and the helpers are the parent class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStorePendingAnalyzeCutTests
{
    /// <summary>
    /// One pass cut inside a chunk is not a drop. The pass after the cut one starts at the oldest pending chunk, its ANALYZE waits on a
    /// lock another session holds until the copy's lock timeout (the finish budget is far longer), so the pass is cut inside that chunk
    /// for the first time: the whole range stays pending and nothing is warned. Once the lock is gone the next pass analyzes the range,
    /// that chunk included, and stamps the heal check.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_CutOnceInAChunk_StaysPending_AndTheNextPassFinishesIt()
        => RunLiveAsync("pending analyze cut once", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var cut = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, cut, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
            }

            var once = (await MarkerAsync(connection, ct))!;
            Assert.Equal(marker.Low, once.AnalyzeFrom);
            Assert.Null(once.HealedDay);
            Assert.Equal(0, cut.CountAtLevel(LogLevel.Warning));
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
        });

    /// <summary>
    /// A chunk cut on two passes in a row is skipped, and only that chunk. Another session holds the oldest pending chunk, so its ANALYZE
    /// waits out the copy's lock timeout on two passes (the finish budget is far longer): the first records the cut, the second skips
    /// the chunk with one Warning that names it and moves the pending range to its upper edge. With the lock gone the next pass analyzes
    /// the chunks after it, not that one, and stamps the heal check, and the pass after takes the done shortcut.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_ChunkCutTwiceInARow_IsSkipped_AndTheChunksAfterItStillRun()
        => RunLiveAsync("pending analyze chunk skipped", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var first = new CapturingTestLogger();
            var second = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, first, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, once.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, once.AnalyzeCut);
                Assert.Equal(0, first.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, second, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Null(skipped.HealedDay);
            Assert.Equal(1, second.CountAtLevel(LogLevel.Warning));
            Assert.Contains(chunks[0].Name, second.Joined, StringComparison.Ordinal);
            Assert.Contains("two passes in a row", second.Joined, StringComparison.Ordinal);

            var rest = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, rest, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(0, rest.CountAtLevel(LogLevel.Warning));
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[1].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[^1].Name, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, next, Reached.AddHours(1), ct, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
            Assert.Equal(marker.Floor, finished.Floor);
        });

    /// <summary>
    /// An ANALYZE that waits out its lock timeout (55P03, a compression job holding the chunk) is a budget cut, not a failure: the range
    /// ANALYZE keeps the chunks before it as analyzed and returns that chunk's edge, naming it.
    /// </summary>
    [Fact]
    public Task ALockTimeout_InThePendingAnalyze_IsABudgetCut_ThatKeepsTheProgress()
        => RunLiveAsync("pending analyze lock timeout", async (connection, connectionString, ct) =>
        {
            var (marker, mat, chunks) = await PendingAnalyzeAsync(connection, ct);
            await using var holder = await HoldChunkAsync(connectionString, chunks[1].Name, ct);
            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '300ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var range = await TimescaleSupport.AnalyzeQueryStoreDailyCopyRangeAsync(connection, mat, marker.Low, marker.Floor, CancellationToken.None, ct);
            Assert.Equal(chunks[1].Start, range.Left);
            Assert.Equal(chunks[1].Name, range.CutIn);
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
        });

    /// <summary><see cref="Timeout.InfiniteTimeSpan"/> as the finish budget is no budget: the pass that makes the copy whole analyzes all
    /// of [Low, F) and stamps the heal check.</summary>
    [Fact]
    public Task AnInfiniteFinishBudget_IsNoBudget()
        => RunLiveAsync("infinite finish budget", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: Timeout.InfiniteTimeSpan));
            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.AnalyzeFrom);
            Assert.Equal(Reached.Date, done.HealedDay);
            Assert.NotNull(await OldestCopiedChunkAnalyzedAsync(connection, done, ct));
        });
}
