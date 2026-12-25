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
/// #10227, split out of <see cref="LegacyQueryStoreHourlyFreezeTests"/> by #10583 so the CI packer can put it on another leg: a pass
/// cancelled during the pending ANALYZE, and a skip whose marker write times out on a held marker row. Both wait out the pass's own
/// timeouts, which is most of the time these tests take. The fixed anchor, the store each test arranges and the helpers are the parent
/// class's.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test here goes through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
public sealed class LegacyQueryStorePendingAnalyzeLockTests
{
    /// <summary>
    /// A pass cancelled while its pending ANALYZE waits propagates the cancel and is not read as a cut. The pass before was cut inside the
    /// oldest pending chunk (another session holds it), so a cancel read as a second cut would skip that chunk with a Warning. The test
    /// cancels the pass once its ANALYZE of that chunk is seen waiting on the lock: the cancel propagates, the marker is as it was, no
    /// Warning is logged, and a session other than the copy's can take the copy's lock. Once the lock on the chunk is gone the next pass
    /// analyzes the range and stamps.
    /// </summary>
    [Fact]
    public Task APassCancelledMidAnalyze_KeepsTheAnalyzePending_AndReleasesTheLock()
        => RunLiveAsync("pending analyze cancelled", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var cancelled = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
                var cutOnce = (await MarkerAsync(connection, ct))!;
                Assert.Equal(chunks[0].Start, cutOnce.AnalyzeCut);

                using var pass = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var run = TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, cancelled, Reached, ct, passToken: pass.Token, finishBudget: TimeSpan.FromMinutes(10));
                Assert.True(await WaitUntilAnalyzeWaitsAsync(connectionString, connection.ProcessID, chunks[0].Name, run, ct));
                await pass.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
                var after = (await MarkerAsync(connection, ct))!;
                Assert.Equal(cutOnce.AnalyzeFrom, after.AnalyzeFrom);
                Assert.Equal(cutOnce.AnalyzeCut, after.AnalyzeCut);
                Assert.Equal(0, cancelled.CountAtLevel(LogLevel.Warning));
            }

            await using (var other = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString))
            {
                await other.OpenAsync(ct);
                await using (var take = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", other))
                {
                    take.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                    Assert.True(await take.ExecuteScalarAsync(ct) is true);
                }

                await using var release = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", other);
                release.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
                Assert.True(await release.ExecuteScalarAsync(ct) is true);
            }

            Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10)));
            var finished = (await MarkerAsync(connection, ct))!;
            Assert.Null(finished.AnalyzeFrom);
            Assert.Equal(Reached.Date, finished.HealedDay);
            Assert.Equal(marker.Floor, finished.Floor);
        });

    /// <summary>
    /// The skip Warning is logged once its marker write lands. Another session holds the oldest pending chunk on three passes, and
    /// the lock timeout cuts the first and the third. On the
    /// second, the one that skips the chunk, a third session holds the marker row past the short write timeout, so the write is cut:
    /// the cut stays recorded as it was and nothing is warned. On the third the write lands, the chunk is skipped and the Warning is
    /// logged once.
    /// </summary>
    [Fact]
    public Task ASkipWhoseMarkerWriteTimesOut_IsWarnedOnce_WhenTheNextPassSkips()
        => RunLiveAsync("pending analyze skip write cut", async (connection, connectionString, ct) =>
        {
            var (marker, _, chunks) = await PendingAnalyzeAsync(connection, ct);
            var warned = new CapturingTestLogger();
            await using (var holder = await HoldChunkAsync(connectionString, chunks[0].Name, ct))
            {
                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, null, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
                Assert.Equal(chunks[0].Start, (await MarkerAsync(connection, ct))!.AnalyzeCut);

                await using (var row = await HoldMarkerRowAsync(connectionString, ct))
                {
                    Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                        connection, warned, Reached, ct, finishBudget: ShortBudgetBelowTheLockTimeout));
                }

                var cutWrite = (await MarkerAsync(connection, ct))!;
                Assert.Equal(marker.Low, cutWrite.AnalyzeFrom);
                Assert.Equal(chunks[0].Start, cutWrite.AnalyzeCut);
                Assert.Contains("could not write where its ANALYZE of the copied chunks stopped", warned.Joined, StringComparison.Ordinal);
                Assert.Equal(0, warned.CountAtLevel(LogLevel.Warning));

                Assert.Equal(QueryStoreDailyCopyOutcome.Done, await TimescaleSupport.CopyLegacyQueryStoreDailyAsync(
                    connection, warned, Reached, ct, finishBudget: TimeSpan.FromMinutes(10), lockTimeout: HeldChunkLockTimeout));
            }

            var skipped = (await MarkerAsync(connection, ct))!;
            Assert.Equal(chunks[0].End, skipped.AnalyzeFrom);
            Assert.Null(skipped.AnalyzeCut);
            Assert.Equal(1, warned.CountAtLevel(LogLevel.Warning));
        });
}
