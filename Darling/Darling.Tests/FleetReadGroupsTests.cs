/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#nullable enable

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>#12020: the fleet overview runs its reads as three groups side by side. These tests drive the helper that runs the
/// groups with gates in place of reads, so they need no store and no clock: a gate opens when the test says so.</summary>
public sealed class FleetReadGroupsTests
{
    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>A group that parks until the token it was given is cancelled, and says when it has started and when it has ended.</summary>
    private sealed class ParkedGroup
    {
        private readonly TaskCompletionSource _started = Gate();
        private int _ended;

        public Task Started => _started.Task;

        public bool Ended => Volatile.Read(ref _ended) == 1;

        public async Task<int> RunAsync(CancellationToken token)
        {
            _started.SetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, token);
                return 0;
            }
            finally
            {
                Volatile.Write(ref _ended, 1);
            }
        }
    }

    /// <summary>All three groups are started before any of them finishes, and the results come back by group.</summary>
    [Fact(Timeout = 60_000)]
    public async Task AllThreeGroups_AreStartedBeforeAnyFinishes_AndTheirResultsComeBackByGroup()
    {
        var started = new[] { Gate(), Gate(), Gate() };
        var release = Gate();

        async Task<T> Group<T>(int index, T result)
        {
            started[index].SetResult();
            await release.Task;
            return result;
        }

        var run = DarlingFleetReader.RunGroupsAsync(
            _ => Group(0, "a"), _ => Group(1, 2), _ => Group(2, 3.5), TestContext.Current.CancellationToken);

        await Task.WhenAll(started.Select(s => s.Task));
        Assert.False(run.IsCompleted, "no group had finished when the last one started");
        release.SetResult();

        Assert.Equal(("a", 2, 3.5), await run);
    }

    /// <summary>One group's failure reaches the caller as the exception that group threw, not an aggregate and not the cancel it caused
    /// in the others, and the other groups have ended by the time the call returns.</summary>
    [Fact(Timeout = 60_000)]
    public async Task AFailingGroup_ReachesTheCallerAsItself_AndTheOthersHaveEndedWhenTheCallReturns()
    {
        var b = new ParkedGroup();
        var c = new ParkedGroup();
        var boom = new InvalidOperationException("one read failed");

        async Task<int> Fail(CancellationToken _)
        {
            await Task.WhenAll(b.Started, c.Started);
            throw boom;
        }

        var run = DarlingFleetReader.RunGroupsAsync(
            Fail,
            b.RunAsync,
            c.RunAsync,
            TestContext.Current.CancellationToken);

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => run);

        Assert.Same(boom, thrown);
        Assert.True(b.Ended, "the second group ended before the call returned");
        Assert.True(c.Ended, "the third group ended before the call returned");
    }

    /// <summary>A cancel by the caller reaches every group and surfaces as a cancellation, with every group ended.</summary>
    [Fact(Timeout = 60_000)]
    public async Task ACancelByTheCaller_SurfacesAsACancellation_WithEveryGroupEnded()
    {
        var a = new ParkedGroup();
        var b = new ParkedGroup();
        var c = new ParkedGroup();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

        var run = DarlingFleetReader.RunGroupsAsync(a.RunAsync, b.RunAsync, c.RunAsync, cts.Token);
        await Task.WhenAll(a.Started, b.Started, c.Started);
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);

        Assert.True(a.Ended && b.Ended && c.Ended, "every group ended before the call returned");
    }

    /// <summary>Three groups labelling their statements at the same moment each get their own step name: a step opened in one flow is not
    /// seen by another, and the scope's statement list takes all three adds.</summary>
    [Fact(Timeout = 60_000)]
    public async Task GroupsRunningAtOnce_LabelTheirOwnStatements_ThroughTheSharedScope()
    {
        using var opened = ReadScope.Open(null);
        var inStep = new[] { Gate(), Gate(), Gate() };
        var allInStep = Gate();

        async Task<int> Group(int index)
        {
            using (ReadScope.Step($"fleet:group{index}"))
            {
                inStep[index].SetResult();
                await allInStep.Task;
                opened.Scope.AddStatement("SELECT 1", durationMs: 1 + index, rows: index);
            }

            return index;
        }

        var run = DarlingFleetReader.RunGroupsAsync(_ => Group(0), _ => Group(1), _ => Group(2), TestContext.Current.CancellationToken);
        await Task.WhenAll(inStep.Select(s => s.Task));
        allInStep.SetResult();
        await run;

        var labelByRows = opened.Scope.Snapshot().ToDictionary(t => t.Rows!.Value, t => t.Label);
        Assert.Equal(new[] { "fleet:group0", "fleet:group1", "fleet:group2" }, new[] { labelByRows[0], labelByRows[1], labelByRows[2] });
    }
}
