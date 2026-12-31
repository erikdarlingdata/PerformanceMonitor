/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11654: the read lock wait line names what the read waited behind. A writer takes the store lock through
/// <c>AcquireWriteLock</c> from a named method and holds it, and a read in a tally scope waits. The tally's text names the
/// method. Collection <c>timing</c>: the lock is one static for the whole process, and the test holds it against a read.
/// </summary>
[Collection("timing")]
public sealed class ReadLockWaitHolderTests : IDisposable
{
    private static readonly TimeSpan Hold = TimeSpan.FromMilliseconds(300);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_11654_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;

    public ReadLockWaitHolderTests()
    {
        Directory.CreateDirectory(_dir);
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>The writer. Its name is what the tally must print, since <c>AcquireWriteLock</c> takes it from the caller.</summary>
    private void HoldForArchiveExport(ManualResetEventSlim held, ManualResetEventSlim release)
    {
        using var write = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(60));
        held.Set();
        release.Wait(TimeSpan.FromSeconds(60));
    }

    [Fact]
    public async Task AReadThatWaitsBehindAWriter_NamesTheWriterMemberAndTheWait()
    {
        var held = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var writer = Task.Run(() => HoldForArchiveExport(held, release));
        string text;
        long lockWaitMs;
        try
        {
            Assert.True(held.Wait(TimeSpan.FromSeconds(60)), "the writer never took the lock");
            var reader = Task.Run(() =>
            {
                using var tally = ReadLockWaitTally.Begin();
                using var read = _duckDb.AcquireReadLock();
                return (tally.DescribeLockWait(), (long)tally.LockWait.TotalMilliseconds);
            });
            Assert.True(
                SpinWait.SpinUntil(() => DuckDbInitializer.WaitingReadCountForTests >= 1, TimeSpan.FromSeconds(60)),
                "the read never waited for the lock");
            var seenWaiting = Stopwatch.StartNew();
            SpinWait.SpinUntil(() => seenWaiting.Elapsed >= Hold);
            release.Set();
            (text, lockWaitMs) = await reader.WaitAsync(TimeSpan.FromSeconds(60));
        }
        finally
        {
            release.Set();
            await writer.WaitAsync(TimeSpan.FromSeconds(60));
        }

        var m = Regex.Match(text, @"^read lock wait (\d+) ms over 1 connections \(behind HoldForArchiveExport (\d+) ms\)$");
        Assert.True(m.Success, text);
        var behindMs = long.Parse(m.Groups[2].Value);
        Assert.InRange(behindMs, (long)Hold.TotalMilliseconds - 50, lockWaitMs);
    }

    [Fact]
    public async Task AReadThatDoesNotWait_KeepsTheTextItAlwaysHad()
    {
        var text = await Task.Run(() =>
        {
            using var tally = ReadLockWaitTally.Begin();
            using var read = _duckDb.AcquireReadLock();
            return tally.DescribeLockWait();
        });

        Assert.Matches(@"\d+ ms over 1 ", text);
        Assert.DoesNotContain("behind", text);
    }

    /// <summary>A wait that crossed two holds, with a writer queued behind the first, is split with no instant counted twice.</summary>
    [Fact]
    public void AWaitAcrossTwoHolds_IsSplitAmongBothAndNeverCountedTwice()
    {
        var ms = Stopwatch.Frequency / 1000;
        /* Far in the future, so no real wait of this process overlaps the spans. */
        var t0 = Stopwatch.GetTimestamp() + (3600 * Stopwatch.Frequency);
        StoreLockWaitHistory.RecordHold(-1001, "SplitHoldOne", t0 - (200 * ms), t0 + (600 * ms));
        StoreLockWaitHistory.RecordHold(-1002, "SplitHoldTwo", t0 + (800 * ms), t0 + (1400 * ms));
        /* Queued from before the first hold ends until the second begins: only the gap after the first hold is its own. */
        StoreLockWaitHistory.RecordQueued("SplitQueued", "File.cs", t0 + (100 * ms), t0 + (800 * ms));

        var split = StoreLockWaitHistory.Attribute(t0, t0 + (1000 * ms));

        Assert.Equal(600 * ms, split["SplitHoldOne"]);
        Assert.Equal(200 * ms, split["SplitHoldTwo"]);
        Assert.Equal(200 * ms, split["SplitQueued" + StoreLockWaitHistory.QueuedMark]);
    }

    [Fact]
    public void AWaitWithinTheFloor_AttributesNothing()
    {
        var ms = Stopwatch.Frequency / 1000;
        var t0 = Stopwatch.GetTimestamp() + (7200 * Stopwatch.Frequency);
        StoreLockWaitHistory.RecordHold(-1003, "FloorHold", t0 - (50 * ms), t0 + (50 * ms));

        Assert.Empty(StoreLockWaitHistory.Attribute(t0, t0 + (5 * ms)));
        Assert.NotEmpty(StoreLockWaitHistory.Attribute(t0, t0 + (50 * ms)));
    }

    [Fact]
    public void TheLine_NamesTheThreeLongestAndCountsTheRest_AndAnInnerTallyPassesItsHoldersOut()
    {
        var ms = Stopwatch.Frequency / 1000;
        using var outer = ReadLockWaitTally.Begin();
        using (var inner = ReadLockWaitTally.Begin())
        {
            inner.RecordHolders(new Dictionary<string, long> { ["Small"] = 5 * ms, ["Big"] = 900 * ms, ["Mid"] = 300 * ms });
        }

        outer.RecordHolders(new Dictionary<string, long> { ["Big"] = 100 * ms, ["Tiny"] = 1 * ms, ["Low"] = 50 * ms });

        var line = outer.DescribeLockWait();
        Assert.Contains("over 0 ", line);
        Assert.Contains("Big 1000 ms, Mid 300 ms, Low 50 ms, and 2 more", line);
    }
}
