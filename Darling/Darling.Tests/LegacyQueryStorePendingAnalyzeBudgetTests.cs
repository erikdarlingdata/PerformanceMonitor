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
/// pending ANALYZE cut by the finish budget during a lock wait, in the first chunk and in the last. Each cut waits out the finish
/// budget, which is most of the time these tests take. The fixed anchor, the store each test arranges and the helpers are the parent
/// class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStorePendingAnalyzeBudgetTests
{
    /// <summary>
    /// The cut the default settings make: the finish budget cancels the ANALYZE of the oldest pending chunk while it waits on a lock
    /// another session holds. The first such pass records the cut in that chunk and nothing is warned, and the pass is recorded on the
    /// short write timeout (the cut moved the copy on), so the failure count clears. The second skips the chunk with one Warning and
    /// moves the pending range to its upper edge. With the lock gone the next pass analyzes the chunks after it and stamps.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_CutByTheFinishBudget_IsRecordedOnce_ThenTheChunkIsSkipped()
        => RunLiveAsync("pending analyze budget cut", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            await SetFailuresAsync(connection, 2, ct);
            var first = new CapturingTestLogger();
            var second = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, first, Reached, ct, finishBudget: ShortBudgetBelowTheLockTimeout));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, once.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, once.AnalyzeCut);
                Assert.Null(once.HealedDay);
                Assert.Equal(0, first.CountAtLevel(LogLevel.Warning));
                Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
                Assert.Equal(0, await TimescaleSupport.ReadQueryStoreDailyCopyFailuresAsync(connection, ct));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, second, Reached, ct, finishBudget: ShortBudgetBelowTheLockTimeout));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Null(skipped.HealedDay);
            Assert.Equal(1, second.CountAtLevel(LogLevel.Warning));
            Assert.Contains(chunks[0].Name, second.Joined, StringComparison.Ordinal);
            Assert.Contains("two passes in a row", second.Joined, StringComparison.Ordinal);

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[0].Name, ct));
            Assert.Equal(1L, await AnalyzeCountAsync(connection, chunks[1].Name, ct));
        });

    /// <summary>
    /// Skipping the last pending chunk leaves nothing pending. Another session holds the newest chunk of [Low, F), so on two passes its
    /// ANALYZE is cut (by the lock timeout, then by the finish budget): the first analyzes the chunks before it and records the cut, the second skips it with one Warning
    /// that says it was the last copied chunk, clears the pending edge and stamps the heal check on the short write timeout (the finish
    /// budget is spent by then). With the lock gone the next pass takes the done shortcut.
    /// </summary>
    [Fact]
    public Task APendingAnalyze_LastChunkCutTwiceInARow_IsSkipped_AndTheHealCheckIsStamped()
        => RunLiveAsync("pending analyze last chunk skipped", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            Assert.True(chunks[^1].End >= marker.Floor);
            var skips = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[^1].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, skips, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
                var once = (await MarkerAsync(connection, ct))!;
                Assert.Equal(chunks[^1].Start, once.AnalyzeFrom);
                Assert.Equal(chunks[^1].Start, once.AnalyzeCut);
                Assert.Equal(0, skips.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, skips, Reached, ct, finishBudget: ShortBudgetBelowTheLockTimeout));
            }

            var done = (await MarkerAsync(connection, ct))!;
            Assert.Null(done.AnalyzeFrom);
            Assert.Null(done.AnalyzeCut);
            Assert.Equal(Reached.Date, done.HealedDay);
            Assert.Equal(1, skips.CountAtLevel(LogLevel.Warning));
            Assert.Contains("It was the last copied chunk left to analyze", skips.Joined, StringComparison.Ordinal);
            Assert.Contains(chunks[^1].Name, skips.Joined, StringComparison.Ordinal);
            Assert.Equal(0L, await AnalyzeCountAsync(connection, chunks[^1].Name, ct));

            var next = new CapturingTestLogger();
            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, next, Reached.AddHours(1), ct, finishBudget: TimeSpan.FromMinutes(10)));
            Assert.Contains("so this pass checks nothing", next.Joined, StringComparison.Ordinal);
        });
}
