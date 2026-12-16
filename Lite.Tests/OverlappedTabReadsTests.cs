/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11847: the reads of one tab load that take nothing from each other start together, so the tab costs its slowest read and not
/// their sum. Each read here blocks until the test releases it, and the test asserts the next read had already started.
/// </summary>
public sealed class OverlappedTabReadsTests
{
    private static readonly TimeSpan s_giveUp = TimeSpan.FromSeconds(10);

    /// <summary>A read that reports it started and then waits for the test to let it finish.</summary>
    private sealed class BlockedRead<T>
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<T> _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool Started => _started.Task.IsCompleted;

        public Task<T> Read()
        {
            _started.TrySetResult();
            return _release.Task;
        }

        public void Release(T value) => _release.TrySetResult(value);

        public void Fail(Exception ex) => _release.TrySetException(ex);

        public Task WaitStartedAsync() => _started.Task.WaitAsync(s_giveUp);
    }

    /// <summary>What the parts painted, in order. Parts resume on pool threads here, so it takes a lock.</summary>
    private sealed class Painted
    {
        private readonly List<string> _items = new();

        public void Add(string item)
        {
            lock (_items) { _items.Add(item); }
        }

        public int Count { get { lock (_items) { return _items.Count; } } }

        public string[] Snapshot()
        {
            lock (_items) { return _items.ToArray(); }
        }
    }

    [Fact]
    public async Task TheMemoryOverview_StartsAllThreeReadsBeforeAnyOfThemReturns_AndPaintsEachPartAsItsReadsReturn()
    {
        var stats = new BlockedRead<string>();
        var trend = new BlockedRead<int>();
        var grantTrend = new BlockedRead<int>();
        var painted = new Painted();

        var load = ServerTab.LoadMemoryOverviewAsync(
            stats.Read, trend.Read, grantTrend.Read,
            s => painted.Add($"summary {s}"),
            (t, g) => painted.Add($"chart {t + g}"));

        /* None has been released: every read has started anyway. The old order started the second only after the first returned. */
        await Task.WhenAll(stats.WaitStartedAsync(), trend.WaitStartedAsync(), grantTrend.WaitStartedAsync());
        Assert.Equal(0, painted.Count);

        /* The slowest read is the first one started: the others' parts paint without waiting for it. */
        trend.Release(1);
        grantTrend.Release(2);
        await WaitForAsync(() => painted.Count == 1);
        Assert.Equal("chart 3", painted.Snapshot()[0]);
        Assert.False(load.IsCompleted);

        stats.Release("ok");
        await load.WaitAsync(s_giveUp);
        Assert.Equal(new[] { "chart 3", "summary ok" }, painted.Snapshot());
    }

    [Fact]
    public async Task TheMemoryOverview_AFailedChartRead_StillPaintsTheSummary_AndTheLoadFails()
    {
        var painted = new Painted();

        var load = ServerTab.LoadMemoryOverviewAsync(
            () => Task.FromResult("ok"),
            () => Task.FromException<int>(new InvalidOperationException("trend read failed")),
            () => Task.FromResult(2),
            s => painted.Add($"summary {s}"),
            (t, g) => painted.Add("chart"));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => load.WaitAsync(s_giveUp));
        Assert.Equal("trend read failed", ex.Message);
        Assert.Equal(new[] { "summary ok" }, painted.Snapshot());
    }

    [Fact]
    public async Task TheCpuTab_StartsTheSchedulerLoadBeforeTheUtilizationReadReturns_AndEachDrawsWhenItsReadReturns()
    {
        var cpu = new BlockedRead<int>();
        var scheduler = new BlockedRead<int>();
        var painted = new Painted();

        var load = ServerTab.LoadCpuTabAsync(
            cpu.Read,
            c => painted.Add($"cpu {c}"),
            async () => painted.Add($"scheduler {await scheduler.Read()}"));

        await Task.WhenAll(cpu.WaitStartedAsync(), scheduler.WaitStartedAsync());
        Assert.Equal(0, painted.Count);

        /* The scheduler's read returns first and draws while the utilization read is still out. */
        scheduler.Release(7);
        await WaitForAsync(() => painted.Count == 1);
        Assert.Equal("scheduler 7", painted.Snapshot()[0]);
        Assert.False(load.IsCompleted);

        cpu.Release(5);
        await load.WaitAsync(s_giveUp);
        Assert.Equal(new[] { "scheduler 7", "cpu 5" }, painted.Snapshot());
    }

    [Fact]
    public async Task TheCpuTab_AFailedUtilizationRead_DoesNotStopTheSchedulerLoad()
    {
        var scheduler = new BlockedRead<int>();
        var painted = new Painted();

        var load = ServerTab.LoadCpuTabAsync(
            () => Task.FromException<int>(new InvalidOperationException("cpu read failed")),
            c => painted.Add("cpu"),
            async () => painted.Add($"scheduler {await scheduler.Read()}"));

        await scheduler.WaitStartedAsync();
        Assert.False(load.IsCompleted);

        scheduler.Release(3);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => load.WaitAsync(s_giveUp));
        Assert.Equal("cpu read failed", ex.Message);
        Assert.Equal(new[] { "scheduler 3" }, painted.Snapshot());
    }

    [Fact]
    public async Task ThePrelude_StartsTheEngineFactsTheDataStartAndTheCollectorRunsTogether_AndFinishesAllBeforeTheTabReads()
    {
        var facts = new BlockedRead<int>();
        var dataStart = new BlockedRead<int>();
        var runs = new BlockedRead<int>();

        var prelude = ServerTab.ReadTabPreludeAsync(
            async () => await facts.Read(), async () => await dataStart.Read(), async () => await runs.Read(),
            collectorRunsNeedEngineFacts: false, CancellationToken.None);

        await Task.WhenAll(facts.WaitStartedAsync(), dataStart.WaitStartedAsync(), runs.WaitStartedAsync());

        /* The X axis start is one of the prelude's reads, so the tab's loader (which draws the charts) starts only after it returned. */
        facts.Release(1);
        runs.Release(1);
        await Task.Delay(50);
        Assert.False(prelude.IsCompleted);

        dataStart.Release(1);
        await prelude.WaitAsync(s_giveUp);
    }

    [Fact]
    public async Task ThePrelude_ReadsTheCollectorRunsAfterTheEngineFacts_WhenTheEditionIsStillUnknown()
    {
        var facts = new BlockedRead<int>();
        var dataStart = new BlockedRead<int>();
        var runs = new BlockedRead<int>();

        var prelude = ServerTab.ReadTabPreludeAsync(
            async () => await facts.Read(), async () => await dataStart.Read(), async () => await runs.Read(),
            collectorRunsNeedEngineFacts: true, CancellationToken.None);

        /* The facts and the data start overlap. The runs wait: on an Azure SQL Database they read nothing, and the facts say whether it is one. */
        await Task.WhenAll(facts.WaitStartedAsync(), dataStart.WaitStartedAsync());
        dataStart.Release(1);
        await Task.Delay(50);
        Assert.False(runs.Started);

        facts.Release(1);
        await runs.WaitStartedAsync();
        runs.Release(1);
        await prelude.WaitAsync(s_giveUp);
    }

    [Fact]
    public async Task ThePrelude_DoesNotStartTheLateCollectorRunsRead_ForASupersededPass()
    {
        using var cts = new CancellationTokenSource();
        var runsStarted = false;

        await ServerTab.ReadTabPreludeAsync(
            () => { cts.Cancel(); return Task.CompletedTask; },
            () => Task.CompletedTask,
            () => { runsStarted = true; return Task.CompletedTask; },
            collectorRunsNeedEngineFacts: true, cts.Token);

        Assert.False(runsStarted);
    }

    [Fact]
    public async Task RunOverlapped_AwaitsEveryPart_BeforeRethrowingTheFirstFailure()
    {
        var slow = new BlockedRead<int>();
        var finished = false;

        var run = ServerTab.RunOverlappedAsync(
            () => Task.FromException(new InvalidOperationException("first")),
            async () => { await slow.Read(); finished = true; });

        await slow.WaitStartedAsync();
        Assert.False(run.IsCompleted);

        slow.Release(1);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => run.WaitAsync(s_giveUp));
        Assert.Equal("first", ex.Message);
        Assert.True(finished);
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + s_giveUp;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "the part was not painted");
            await Task.Delay(5);
        }
    }
}
