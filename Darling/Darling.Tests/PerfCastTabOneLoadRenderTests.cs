/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11075: one user action on the PerfCast tab starts one load. Every read is held on a task the test releases, so the count of reads
/// started is read while the load runs and no clock decides it. A refresh that lands while the picked server's load runs (the Refresh
/// button, the tab reselected) waits for that load, a newer pick stops the old load and starts one new one, and a tab open's slow-load
/// line names the wait and the server list read before the projection read.
/// </summary>
public sealed class PerfCastTabOneLoadRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static readonly DarlingServer[] Servers =
    {
        new(5, "Sales", "Sales", true, null),
        new(6, "Billing", "Billing", true, null),
        new(7, "Tenant01", "Tenant01", true, null),
    };

    private static CpuProjection Projection()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "Sales"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            Array.Empty<PerfCastAssumption>(),
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 63, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    /// <summary>A read that counts each start, keeps its query and token, and answers when the test releases it. #11136: every held read
    /// of the class completes its awaiters inline, on the test's thread where SetResult runs, so the read's answer reaches the tab's await
    /// through the dispatcher alone. Released with continuations run asynchronously, the completion of <c>WaitAsync(token)</c> waits for a
    /// thread pool worker first, and a busy pool can outlast <see cref="WaitUntilAsync"/>'s 200 dispatcher turns.</summary>
    private sealed class HeldReads
    {
        public TaskCompletionSource<ViewerPerfCastRead> Release { get; } = new();
        public List<(ViewerPerfCastQuery Query, CancellationToken Token)> Started { get; } = new();

        public Task<ViewerPerfCastRead> Read(ViewerPerfCastQuery query, CancellationToken token)
        {
            Started.Add((query, token));
            return Release.Task.WaitAsync(token);
        }
    }

    [Fact]
    public void AServerPick_StartsOneLoad_AndARefreshWhileItRunsStartsNoSecond()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var reads = new HeldReads();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => Task.FromResult<IReadOnlyList<DarlingServer>>(Servers));

            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = Servers[1];
            Assert.Single(reads.Started);
            Assert.Equal(6, reads.Started[0].Query.Server.ServerId);

            /* The Refresh button or the tab reselected while the pick's load is held: it waits for that load. */
            var refresh = tab.RefreshAsync();
            Assert.Single(reads.Started);
            Assert.False(refresh.IsCompleted, "the refresh returned before the pick's load it waits for");

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await refresh;
            Assert.Single(reads.Started);
            Assert.False(reads.Started[0].Token.IsCancellationRequested, "the pick's load was stopped by a refresh of the same pick");
            Assert.StartsWith("Last refreshed ", Named<TextBlock>(tab, "LastRefreshedIndicator").Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void AFirstOpen_StartsOneLoad_AndASecondRefreshDuringItStartsNoSecond()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var reads = new HeldReads();
            var serverList = new TaskCompletionSource<IReadOnlyList<DarlingServer>>();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => serverList.Task);

            tab.BeginOpen();
            var open = tab.RefreshAsync();
            Assert.Empty(reads.Started);

            serverList.SetResult(Servers);
            await WaitUntilAsync(() => reads.Started.Count > 0);
            Assert.Single(reads.Started);

            /* The server list is in, so a second refresh reaches its load at once: it waits for the open's load. */
            var again = tab.RefreshAsync();
            Assert.Single(reads.Started);
            Assert.False(again.IsCompleted, "the second refresh returned before the open's load it waits for");

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await open;
            await again;
            Assert.Single(reads.Started);
            Assert.False(reads.Started[0].Token.IsCancellationRequested, "the open's load was stopped by a second refresh");
        });
    }

    [Fact]
    public void ANewerPickDuringAHeldLoad_StopsTheOldLoad_AndStartsOneNewLoad()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var reads = new HeldReads();
            tab.InitializeWith(Servers, reads.Read);

            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = Servers[1];
            Assert.Single(reads.Started);

            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = Servers[2];
            Assert.Equal(2, reads.Started.Count);
            Assert.True(reads.Started[0].Token.IsCancellationRequested, "the older pick's load was not stopped");
            Assert.False(reads.Started[1].Token.IsCancellationRequested);
            Assert.Equal(7, reads.Started[1].Query.Server.ServerId);

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await WaitUntilAsync(() => Named<TextBlock>(tab, "LastRefreshedIndicator").Text.Length > 0);
            Assert.Equal(2, reads.Started.Count);
        });
    }

    [Fact]
    public void AnOpensSlowLoadLine_NamesTheWaitAndTheServerListReadBeforeTheProjectionRead()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab { SlowThresholdMs = 0 };
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            var reads = new HeldReads();
            var serverList = new TaskCompletionSource<IReadOnlyList<DarlingServer>>();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => serverList.Task);

            tab.BeginOpen();
            var open = tab.RefreshAsync();
            Assert.Empty(reads.Started);
            serverList.SetResult(Servers);
            await WaitUntilAsync(() => reads.Started.Count > 0);
            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await open;

            var line = Assert.Single(lines);
            Assert.StartsWith("slow load: PerfCast > Sales took ", line, StringComparison.Ordinal);
            Assert.Contains(PerfCastTab.OpenWaitPhase + " ", line, StringComparison.Ordinal);
            Assert.Contains("server list read ", line, StringComparison.Ordinal);
            Assert.Contains("perfcast projection read ", line, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ALaneReplayDuringTheOpensLoad_StartsNoSecondLoad_AndTheRefreshButtonStillReadsAgain()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var reads = new HeldReads();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => Task.FromResult<IReadOnlyList<DarlingServer>>(Servers));
            var lanes = new ViewerRefreshLanes();
            Task RunLane() => lanes.RunLaneWithReplayAsync(() => false, replay => tab.RefreshAsync(replay));

            tab.BeginOpen();
            var open = RunLane();
            Assert.Single(reads.Started);

            /* A sidebar click, or the tab left and selected again, while the open's read is held: the lane is busy, so it asks the
               running pass to go round once more, and that replay lands after the open's load for the same picks. */
            var sidebar = RunLane();
            Assert.True(sidebar.IsCompleted, "the lane did not queue the second trigger behind the open's pass");
            tab.BeginOpen();
            var reselected = RunLane();
            Assert.True(reselected.IsCompleted);

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await open;
            Assert.Single(reads.Started);
            Assert.StartsWith("Last refreshed ", Named<TextBlock>(tab, "LastRefreshedIndicator").Text, StringComparison.Ordinal);

            /* The Refresh button after the load reads again. */
            await tab.RefreshAsync();
            Assert.Equal(2, reads.Started.Count);
        });
    }

    [Fact]
    public void AnOpenThatJoinsAPicksLoad_WritesOneLineFromTheOpen()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab { SlowThresholdMs = 0 };
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            var reads = new HeldReads();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => Task.FromResult<IReadOnlyList<DarlingServer>>(Servers));

            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = Servers[1];
            Assert.Single(reads.Started);

            /* The tab is opened while the pick's load is held: the open joins that load. */
            tab.BeginOpen();
            var open = tab.RefreshAsync();
            Assert.Single(reads.Started);
            Assert.False(open.IsCompleted);

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await open;
            Assert.Single(reads.Started);

            /* The pick's load writes its own line from the pick, and the open writes one from the open. */
            var openLine = Assert.Single(lines, l => l.Contains(PerfCastTab.OpenWaitPhase + " ", StringComparison.Ordinal));
            Assert.StartsWith("slow load: PerfCast > Billing took ", openLine, StringComparison.Ordinal);
            Assert.Contains("server list read ", openLine, StringComparison.Ordinal);
            Assert.Contains(PerfCastTab.JoinWaitPhase + " ", openLine, StringComparison.Ordinal);
            Assert.Equal(2, lines.Count);
        });
    }

    [Fact]
    public void ARefreshDuringOneServersLoad_ThenAPickOfAnother_ThenARefresh_JoinsTheNewPicksLoad()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var reads = new HeldReads();
            tab.InitializeWith(Servers, reads.Read, serverListRead: () => Task.FromResult<IReadOnlyList<DarlingServer>>(Servers));
            var picker = Named<ComboBox>(tab, "ServerComboBox");

            picker.SelectedItem = Servers[1];
            var first = tab.RefreshAsync();
            Assert.Single(reads.Started);

            picker.SelectedItem = Servers[2];
            Assert.Equal(2, reads.Started.Count);
            Assert.True(reads.Started[0].Token.IsCancellationRequested, "the older pick's load was not stopped");

            var second = tab.RefreshAsync();
            Assert.Equal(2, reads.Started.Count);
            Assert.False(second.IsCompleted, "the refresh returned before the new pick's load it waits for");

            reads.Release.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await first;
            await second;
            Assert.Equal(2, reads.Started.Count);
            Assert.Equal(7, reads.Started[1].Query.Server.ServerId);
            Assert.False(reads.Started[1].Token.IsCancellationRequested, "the new pick's load was stopped by a refresh of the same pick");
        });
    }

    private static T Named<T>(PerfCastTab tab, string name) => (T)tab.FindName(name);

    /// <summary>Yields to the dispatcher until <paramref name="done"/> holds, at most 200 turns (a bound, not a clock), and fails past
    /// them.</summary>
    private static async Task WaitUntilAsync(Func<bool> done)
    {
        for (var turn = 0; turn < 200; turn++)
        {
            if (done())
            {
                return;
            }

            await Task.Yield();
        }

        Assert.Fail("the awaited step never happened");
    }
}
