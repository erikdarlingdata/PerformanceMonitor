/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11847: the post-round alert checks of one sweep run together, so a server that waits out a network timeout does not delay
/// another server's alerts. One sweep is in flight, and a round that ends during a sweep leaves one pending sweep behind it.
/// The checks here stand in for <c>CheckPerformanceAlerts</c>; each blocks on a gate the test opens, so a check that overlapped
/// another sweep's would be seen.
/// </summary>
public sealed class AlertSweepRunnerTests
{
    private static List<ServerSummaryItem> Servers(int count, int firstId = 1) =>
        Enumerable.Range(firstId, count).Select(id => new ServerSummaryItem { ServerId = id, DisplayName = "Server " + id }).ToList();

    /// <summary>A check that records how many checks ran at once, the order they started, and waits for the test to release it.</summary>
    private sealed class GatedChecks
    {
        private int _running;
        public int MaxRunning;
        public readonly ConcurrentQueue<int> Started = new();
        public readonly SemaphoreSlim Release = new(0);
        public readonly SemaphoreSlim StartedSignal = new(0);

        public async Task CheckAsync(ServerSummaryItem summary)
        {
            var now = Interlocked.Increment(ref _running);
            int seen;
            while (now > (seen = Volatile.Read(ref MaxRunning)) && Interlocked.CompareExchange(ref MaxRunning, now, seen) != seen)
            {
            }

            Started.Enqueue(summary.ServerId);
            StartedSignal.Release();
            await Release.WaitAsync();
            Interlocked.Decrement(ref _running);
        }
    }

    [Fact]
    public async Task ACheckThatNeverCompletes_DoesNotStopAnotherServersCheckFromStartingAndCompleting()
    {
        var finished = new ConcurrentQueue<int>();
        var started = new ConcurrentQueue<int>();
        var stuck = new TaskCompletionSource();
        var runner = new AlertSweepRunner(async summary =>
        {
            started.Enqueue(summary.ServerId);
            if (summary.ServerId == 1)
            {
                /* The unresponsive server: its live msdb read or alert delivery is waiting out a timeout. */
                await stuck.Task;
            }

            finished.Enqueue(summary.ServerId);
        });

        var sweep = runner.RequestAsync(Servers(3));

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (finished.Count < 2 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Equal([1, 2, 3], started.ToArray());
        Assert.Equal([2, 3], finished.OrderBy(id => id).ToArray());
        Assert.False(sweep.IsCompleted, "the sweep ends when the stuck check does");

        stuck.SetResult();
        await sweep.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.Equal([1, 2, 3], finished.OrderBy(id => id).ToArray());
    }

    [Fact]
    public async Task ARoundDuringASweep_LeavesOnePendingSweep_NotAnOverlappingOne()
    {
        var checks = new GatedChecks();
        var runner = new AlertSweepRunner(checks.CheckAsync);

        var sweep = runner.RequestAsync(Servers(2, firstId: 1));
        await checks.StartedSignal.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        await checks.StartedSignal.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        /* Two more rounds end while the sweep runs. They return at once, start nothing, and between them leave one sweep. */
        Assert.True(runner.RequestAsync(Servers(2, firstId: 10)).IsCompleted);
        Assert.True(runner.RequestAsync(Servers(2, firstId: 20)).IsCompleted);
        await Task.Delay(200, TestContext.Current.CancellationToken);
        Assert.Equal([1, 2], checks.Started.ToArray());

        checks.Release.Release(10);
        await sweep.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        /* The first sweep ran both its servers, then the newest pending list ran once, every server in it. */
        Assert.Equal([1, 2, 20, 21], checks.Started.ToArray());

        /* Two at a time is one sweep's width: the pending sweep never overlapped the one before it. */
        Assert.Equal(2, checks.MaxRunning);

        /* Idle again: the next round starts a sweep of its own. */
        checks.Release.Release(10);
        await runner.RequestAsync(Servers(1, firstId: 30)).WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.Equal([1, 2, 20, 21, 30], checks.Started.ToArray());
    }

    [Fact]
    public async Task ACheckThatThrows_DoesNotSkipTheServersAfterIt()
    {
        var ran = new List<int>();
        var runner = new AlertSweepRunner(summary =>
        {
            ran.Add(summary.ServerId);
            return summary.ServerId == 2 ? Task.FromException(new InvalidOperationException("boom")) : Task.CompletedTask;
        });

        await runner.RequestAsync(Servers(4)).WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        Assert.Equal([1, 2, 3, 4], ran);

        /* The runner is not left marked as running: the next round sweeps. */
        await runner.RequestAsync(Servers(1, firstId: 9)).WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.Equal([1, 2, 3, 4, 9], ran);
    }
}
