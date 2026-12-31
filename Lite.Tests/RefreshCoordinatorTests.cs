/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #5371: a Lite server tab's timer refresh, tab switches and time-range changes share one in-flight read. A user's
/// trace showed a tab-switch read pending while the timer started a second full refresh beside it (484 s), and the old
/// one-way <c>_isRefreshing</c> check also dropped a tab switch or range change that arrived during a refresh.
/// <see cref="RefreshCoordinator"/> is the seam. The first block drives it with reads the test controls (a gate per
/// pass, released by hand, no sleeps), standing in for "a tab-switch read that is still waiting"; the second block pins
/// the ServerTab wiring by source scan, since the control itself needs a WPF dispatcher and a store.
/// </summary>
public sealed class RefreshCoordinatorTests
{
    /// <summary>One pass the harness started: what it was asked for, what it saw selected, and the gate that holds its read.</summary>
    private sealed class Pass
    {
        internal required RefreshScope Scope { get; init; }
        internal required string Tab { get; init; }
        internal required string Window { get; init; }
        internal required string Compare { get; init; }
        internal required CancellationToken Token { get; init; }
        internal TaskCompletionSource Gate { get; } = new();
        internal bool Painted { get; set; }
    }

    /// <summary>
    /// Stands in for the server tab: <see cref="SelectedTab"/> and <see cref="Window"/> are the UI state a pass reads at
    /// its own start, each pass blocks on a gate the test releases, and a pass paints only if its token was not cancelled
    /// when its read came back (the real pass checks the token at the same boundary).
    /// </summary>
    private sealed class Harness
    {
        internal string SelectedTab = "A";
        internal string Window = "4h";
        internal string Compare = "None";
        internal readonly List<Pass> Passes = new();
        internal readonly List<Exception> Faults = new();
        internal readonly List<string> Paints = new();
        internal int Concurrent;
        internal int MaxConcurrent;
        internal Func<Pass, Exception?>? Fail;
        private readonly Dictionary<int, TaskCompletionSource<Pass>> _started = new();

        private TaskCompletionSource<Pass> StartSignal(int index)
        {
            if (!_started.TryGetValue(index, out var signal))
            {
                _started[index] = signal = new TaskCompletionSource<Pass>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            return signal;
        }

        /// <summary>Completes once pass <paramref name="index"/> has started, so a test never reads state a replay has not reached yet.</summary>
        internal async Task<Pass> Started(int index) => await Completes(StartSignal(index).Task);

        internal RefreshCoordinator Coordinator { get; }

        internal Harness()
        {
            Coordinator = new RefreshCoordinator(RunPassAsync, Faults.Add);
        }

        private async Task RunPassAsync(RefreshScope scope, CancellationToken ct)
        {
            var pass = new Pass { Scope = scope, Tab = SelectedTab, Window = Window, Compare = Compare, Token = ct };
            Passes.Add(pass);
            StartSignal(Passes.Count - 1).TrySetResult(pass);
            Concurrent++;
            MaxConcurrent = Math.Max(MaxConcurrent, Concurrent);
            try
            {
                await pass.Gate.Task;
                if (ct.IsCancellationRequested)
                {
                    return;
                }

                pass.Painted = true;
                Paints.Add($"{scope}:{pass.Tab}:{pass.Window}");
            }
            finally
            {
                Concurrent--;
            }
        }

        /// <summary>Lets pass <paramref name="index"/> finish, or fail if <see cref="Fail"/> says so.</summary>
        internal void Release(int index)
        {
            var pass = Passes[index];
            var failure = Fail?.Invoke(pass);
            if (failure is null)
            {
                pass.Gate.SetResult();
            }
            else
            {
                pass.Gate.SetException(failure);
            }
        }
    }

    private static async Task Completes(Task task)
    {
        var finished = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(30)));
        Assert.Same(task, finished);
        await task;
    }

    private static async Task<T> Completes<T>(Task<T> task)
    {
        var finished = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(30)));
        Assert.Same(task, finished);
        return await task;
    }

    [Fact]
    public async Task PendingTabSwitchRead_StopsATimerTick_FromStartingDuplicateWork()
    {
        var h = new Harness { SelectedTab = "CollectionHealth" };

        /* The user opens Collection Health: its read starts and then waits (248 s in the field trace). */
        var navigation = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.Single(h.Passes);

        /* The timer fires while it waits. On dev this started a second full refresh beside it. */
        var tick = h.Coordinator.PollAsync();
        Assert.Single(h.Passes);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.False(h.Coordinator.HasPending);

        h.Release(0);
        await Completes(navigation);
        await Completes(tick);

        Assert.Single(h.Passes);
        Assert.Equal(new[] { "VisibleTab:CollectionHealth:4h" }, h.Paints);
        Assert.False(h.Coordinator.IsRunning);
        Assert.Equal(1, h.MaxConcurrent);
    }

    [Fact]
    public async Task TabSwitchDuringATimerRefresh_EndsWithTheLatestTabLoaded()
    {
        var h = new Harness { SelectedTab = "Overview" };

        var tick = h.Coordinator.PollAsync();
        Assert.Equal(RefreshScope.Full, h.Passes[0].Scope);

        /* The user moves to Waits while the tick's pass is reading Overview. Dev dropped this switch outright. */
        h.SelectedTab = "Waits";
        var navigation = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.Single(h.Passes);
        Assert.True(h.Passes[0].Token.IsCancellationRequested, "the tick's pass is superseded");
        Assert.True(h.Coordinator.HasPending);

        h.Release(0);
        await h.Started(1);
        Assert.Equal(2, h.Passes.Count);
        Assert.False(h.Passes[0].Painted, "the superseded Overview read must not paint");

        /* The replay reads the selection at ITS start (Waits), the picked tab first (#8647); the tick's wider scope rides along as the
           chrome pass after it, so the badges still refresh. */
        Assert.Equal("Waits", h.Passes[1].Tab);
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[1].Scope);
        Assert.False(h.Passes[1].Token.IsCancellationRequested);

        h.Release(1);
        await h.Started(2);
        Assert.Equal(RefreshScope.Surround, h.Passes[2].Scope);
        h.Release(2);
        await Completes(navigation);
        await Completes(tick);

        Assert.Equal(new[] { "VisibleTab:Waits:4h", "Surround:Waits:4h" }, h.Paints);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.False(h.Coordinator.IsRunning);
    }

    /* #8647: a switch that arrives while a Full pass reads (a newly opened tab's first pass) reads the picked tab FIRST. */
    [Fact]
    public async Task ATabSwitchDuringAFullPass_ReadsThePickedTabBeforeTheRestOfTheFullScope()
    {
        var h = new Harness { SelectedTab = "Overview" };

        var open = h.Coordinator.RequestAsync(RefreshScope.Full);
        h.SelectedTab = "Perfmon";
        var navigation = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.True(h.Passes[0].Token.IsCancellationRequested, "the first pass is superseded");

        h.Release(0);
        await h.Started(1);
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[1].Scope);
        Assert.Equal("Perfmon", h.Passes[1].Tab);
        Assert.Equal(2, h.Passes.Count);

        h.Release(1);
        await h.Started(2);
        Assert.Equal(RefreshScope.Surround, h.Passes[2].Scope);
        h.Release(2);
        await Completes(open);
        await Completes(navigation);

        Assert.Equal(new[] { "VisibleTab:Perfmon:4h", "Surround:Perfmon:4h" }, h.Paints);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.False(h.Coordinator.IsRunning);
    }

    [Fact]
    public async Task ASecondSwitchDuringThePickedTabsRead_StillOwesTheRestOfTheFullScope()
    {
        var h = new Harness { SelectedTab = "Overview" };

        var open = h.Coordinator.RequestAsync(RefreshScope.Full);
        h.SelectedTab = "Perfmon";
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        h.Release(0);
        await h.Started(1);

        /* The user moves on while the picked tab's read waits: that read is dropped, the new tab is read next, and the chrome the first
           half owed is not lost. */
        h.SelectedTab = "Daily Summary";
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.True(h.Passes[1].Token.IsCancellationRequested);
        h.Release(1);
        await h.Started(2);
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[2].Scope);
        Assert.Equal("Daily Summary", h.Passes[2].Tab);

        h.Release(2);
        await h.Started(3);
        Assert.Equal(RefreshScope.Surround, h.Passes[3].Scope);
        h.Release(3);
        await Completes(open);

        Assert.Equal(new[] { "VisibleTab:Daily Summary:4h", "Surround:Daily Summary:4h" }, h.Paints);
        Assert.Equal(1, h.MaxConcurrent);
    }

    [Fact]
    public async Task AFullRequestThatArrivesWithNoSwitch_StillRunsOneWholeFullPass()
    {
        var h = new Harness { SelectedTab = "Overview" };

        var run = h.Coordinator.RequestAsync(RefreshScope.Full);
        _ = h.Coordinator.RequestAsync(RefreshScope.Full);
        h.Release(0);
        await h.Started(1);
        Assert.Equal(RefreshScope.Full, h.Passes[1].Scope);
        h.Release(1);
        await Completes(run);

        Assert.Equal(2, h.Passes.Count);
    }

    [Fact]
    public async Task ASwitchWhenNothingIsRunning_IsOneTabOnlyPass_WithNoChromeAfterIt()
    {
        var h = new Harness { SelectedTab = "Perfmon" };

        var run = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        h.Release(0);
        await Completes(run);

        Assert.Single(h.Passes);
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[0].Scope);
    }

    [Fact]
    public async Task RapidTabChanges_DoNotPileUpRefreshes_OrPaintASupersededTab()
    {
        var h = new Harness { SelectedTab = "A" };

        var first = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        foreach (var tab in new[] { "B", "C", "D", "E", "F" })
        {
            h.SelectedTab = tab;
            _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        }

        /* Five more switches, still one read in flight, and one request remembered rather than five. */
        Assert.Single(h.Passes);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.True(h.Coordinator.HasPending);

        h.Release(0);
        await h.Started(1);
        Assert.Equal(2, h.Passes.Count);
        Assert.Equal("F", h.Passes[1].Tab);
        Assert.False(h.Passes[0].Painted);

        h.Release(1);
        await Completes(first);

        Assert.Equal(new[] { "VisibleTab:F:4h" }, h.Paints);
        Assert.Equal(2, h.Passes.Count);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.False(h.Coordinator.IsRunning);
    }

    [Fact]
    public async Task AFailedRead_ReleasesTheGuard_AndTheNextRefreshWorks()
    {
        var h = new Harness();
        h.Fail = p => p.Tab == "Broken" ? new InvalidOperationException("the read failed") : null;
        h.SelectedTab = "Broken";

        var failed = h.Coordinator.RequestAsync(RefreshScope.Full);
        h.Release(0);
        await Completes(failed);

        var fault = Assert.Single(h.Faults);
        Assert.Equal("the read failed", fault.Message);
        Assert.False(h.Coordinator.IsRunning, "a failed pass must not leave the guard set");

        /* The very next refresh runs, and so does a timer tick. */
        h.SelectedTab = "Fine";
        var next = h.Coordinator.RequestAsync(RefreshScope.Full);
        Assert.Equal(2, h.Passes.Count);
        h.Release(1);
        await Completes(next);
        Assert.Equal(new[] { "Full:Fine:4h" }, h.Paints);

        var tick = h.Coordinator.PollAsync();
        Assert.Equal(3, h.Passes.Count);
        h.Release(2);
        await Completes(tick);
        Assert.False(h.Coordinator.IsRunning);
    }

    [Fact]
    public async Task ASupersededPassThatThrowsNotACancellation_ReportsNoFault_AndTheReplayRuns()
    {
        /* #11933: a superseded pass interrupts its store read, and the store raises its own exception type for that. */
        var h = new Harness();
        h.Fail = p => p.Tab == "Broken" ? new InvalidOperationException("INTERRUPT Error: Interrupted!") : null;
        h.SelectedTab = "Broken";

        var run = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        h.SelectedTab = "Fine";
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);

        h.Release(0);
        await h.Started(1);
        Assert.Equal(2, h.Passes.Count);
        h.Release(1);
        await Completes(run);

        Assert.Empty(h.Faults);
        Assert.Equal(new[] { "VisibleTab:Fine:4h" }, h.Paints);
        Assert.False(h.Coordinator.IsRunning);
    }

    [Fact]
    public async Task AFaultCallbackThatThrows_StillReleasesTheGuard()
    {
        var coordinator = new RefreshCoordinator(
            (_, _) => throw new InvalidOperationException("the read threw before its first await"),
            _ => throw new InvalidOperationException("and so did the log"));

        await Completes(coordinator.RequestAsync(RefreshScope.Full));

        Assert.False(coordinator.IsRunning);
        Assert.False(coordinator.HasPending);
    }

    [Fact]
    public async Task ATimeRangeChangeDuringARefresh_IsRememberedAndReadsTheNewWindow()
    {
        var h = new Harness { SelectedTab = "Queries", Window = "4h" };

        var tick = h.Coordinator.PollAsync();

        /* The user picks 24 hours while the tick's read is still on the old window. Dev's range handler bailed here. */
        h.Window = "24h";
        var rangeChange = h.Coordinator.RequestAsync(RefreshScope.Full);
        Assert.Single(h.Passes);

        h.Release(0);
        await h.Started(1);
        Assert.Equal("24h", h.Passes[1].Window);
        h.Release(1);
        await Completes(rangeChange);
        await Completes(tick);

        Assert.Equal(new[] { "Full:Queries:24h" }, h.Paints);
    }

    [Fact]
    public async Task ATickThatArrivesWhileARequestIsWaiting_AddsNothing()
    {
        var h = new Harness();

        var run = h.Coordinator.RequestAsync(RefreshScope.Full);
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        _ = h.Coordinator.PollAsync();
        _ = h.Coordinator.PollAsync();

        h.Release(0);
        await h.Started(1);
        Assert.Equal(2, h.Passes.Count);
        h.Release(1);
        await h.Started(2);
        h.Release(2);
        await Completes(run);

        /* The switch's tab read, then the Full scope's chrome (#8647); the ticks added nothing. */
        Assert.Equal(3, h.Passes.Count);
        Assert.Equal(1, h.MaxConcurrent);
    }

    [Fact]
    public async Task AWiderRequest_IsNotNarrowedByALaterNarrowerOne()
    {
        var h = new Harness();

        var run = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        _ = h.Coordinator.RequestAsync(RefreshScope.Full);
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);

        h.Release(0);
        await h.Started(1);
        /* The Full request is not narrowed: its chrome still runs, after the picked tab's read (#8647). */
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[1].Scope);
        h.Release(1);
        await h.Started(2);
        Assert.Equal(RefreshScope.Surround, h.Passes[2].Scope);
        h.Release(2);
        await Completes(run);
    }

    [Fact]
    public async Task ACallerThatJoinedARun_CompletesWhenTheWholeRunHasFinished()
    {
        var h = new Harness();

        var first = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        var joined = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.False(joined.IsCompleted, "a joined request waits for the run, replay included, so a button can stay disabled for it");

        h.Release(0);
        await h.Started(1);
        Assert.False(joined.IsCompleted);
        h.Release(1);

        await Completes(joined);
        await Completes(first);
    }

    [Fact]
    public async Task CompareToChangeDuringARunningPass_ReplaysOnceAfterIt_WithTheNewSelection()
    {
        var h = new Harness { SelectedTab = "Overview" };

        var tick = h.Coordinator.PollAsync();

        /* The user picks Yesterday while the tick's pass is repainting. Dev's handler returned on _isRefreshing and
           dropped it: the combo said Yesterday and the grids kept no baseline. */
        h.Compare = "Yesterday";
        var change = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        Assert.Single(h.Passes);
        Assert.True(h.Coordinator.HasPending);

        h.Release(0);
        await h.Started(1);

        /* Once, after the running pass, reading the combo at its own start; the tick's wider scope rides along. */
        Assert.Equal(2, h.Passes.Count);
        Assert.Equal("None", h.Passes[0].Compare);
        Assert.False(h.Passes[0].Painted);
        Assert.Equal("Yesterday", h.Passes[1].Compare);
        Assert.Equal(RefreshScope.VisibleTab, h.Passes[1].Scope);

        h.Release(1);
        await h.Started(2);
        Assert.Equal(RefreshScope.Surround, h.Passes[2].Scope);
        h.Release(2);
        await Completes(change);
        await Completes(tick);

        Assert.Equal(3, h.Passes.Count);
        Assert.Equal(new[] { "VisibleTab:Overview:4h", "Surround:Overview:4h" }, h.Paints);
        Assert.Equal(1, h.MaxConcurrent);
    }

    [Fact]
    public async Task TwoCompareToChangesDuringOnePass_ReplayOnce_WithTheLastSelection()
    {
        var h = new Harness { SelectedTab = "TopQueries" };

        var first = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);

        h.Compare = "Yesterday";
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        h.Compare = "Last week";
        _ = h.Coordinator.RequestAsync(RefreshScope.VisibleTab);

        Assert.Single(h.Passes);
        Assert.True(h.Coordinator.HasPending);

        h.Release(0);
        await h.Started(1);
        Assert.Equal(2, h.Passes.Count);
        Assert.Equal("Last week", h.Passes[1].Compare);

        h.Release(1);
        await Completes(first);

        Assert.Equal(2, h.Passes.Count);
        Assert.Equal(1, h.MaxConcurrent);
        Assert.False(h.Coordinator.IsRunning);
    }

    /// <summary>
    /// #13886: a server tab the test shows and hides. Its pass is the tab's: the sub-tab's read through the coordinator, held by a gate,
    /// then the badges unless the pass was superseded.
    /// </summary>
    private sealed class HideableTab
    {
        internal bool Shown = true;
        internal string Picked = "Overview";
        internal int Badges;
        internal readonly List<(string Tab, CancellationToken Token, TaskCompletionSource Gate)> Reads = new();
        internal readonly List<string> LoadLines = new();
        internal readonly List<Exception> Faults = new();
        internal RefreshCoordinator Coordinator { get; }

        internal HideableTab()
        {
            var firstLoad = new TabFirstLoad(LoadLines.Add, logUnpainted: true);
            Coordinator = new RefreshCoordinator(
                async (scope, ct) =>
                {
                    if (scope != RefreshScope.Surround)
                    {
                        await Coordinator!.ReadTabAsync(token => firstLoad.RunAsync(Picked, Picked, async () =>
                        {
                            var gate = new TaskCompletionSource();
                            Reads.Add((Picked, token, gate));
                            await gate.Task;
                            return 0;
                        }, () => token.IsCancellationRequested, left: () => Coordinator.TabReadStopped), ct);
                    }

                    if (scope != RefreshScope.VisibleTab && !ct.IsCancellationRequested)
                    {
                        Badges++;
                    }
                },
                Faults.Add,
                () => Shown);
        }

        internal void Hide()
        {
            Shown = false;
            Coordinator.StopTabReadIfHidden();
        }

        /// <summary>What the tab does when it is shown: the read it owes, if it owes one.</summary>
        internal Task Show()
        {
            Shown = true;
            return Coordinator.TakeOwedTabRead() ? Coordinator.RequestAsync(RefreshScope.Full) : Task.CompletedTask;
        }
    }

    [Theory]
    [InlineData("cancelled")]
    [InlineData("interrupted")]
    [InlineData("ran to its end")]
    public async Task HidingTheTab_StopsItsRead_AndTheBadgesStillRun(string ending)
    {
        var tab = new HideableTab();
        var run = tab.Coordinator.PollAsync();

        tab.Hide();
        Assert.True(tab.Reads[0].Token.IsCancellationRequested, "the read is stopped at once");

        if (ending == "cancelled") tab.Reads[0].Gate.SetCanceled(TestContext.Current.CancellationToken);
        else if (ending == "interrupted") tab.Reads[0].Gate.SetException(new InvalidOperationException("INTERRUPT Error: Interrupted!"));
        else tab.Reads[0].Gate.SetResult();
        await Completes(run);

        Assert.Equal(1, tab.Badges);
        Assert.Empty(tab.Faults);
        Assert.Empty(tab.LoadLines);

        /* Shown again: the stopped load is no first load, so this one writes the line. */
        var back = tab.Show();
        tab.Reads[1].Gate.SetResult();
        await Completes(back);
        Assert.StartsWith("First load of Overview", Assert.Single(tab.LoadLines), StringComparison.Ordinal);
        Assert.Equal(2, tab.Reads.Count);
    }

    /// <summary>#13886: the pick is made during a full pass, so its replay is split and the tab's half comes first.</summary>
    [Fact]
    public async Task AHiddenTab_StartsNoRead_ForAQueuedPickOrATick_AndReadsTheNewestPickOnceWhenShown()
    {
        var tab = new HideableTab();
        var run = tab.Coordinator.PollAsync();
        tab.Picked = "Waits";
        _ = tab.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        tab.Hide();
        tab.Reads[0].Gate.SetCanceled(TestContext.Current.CancellationToken);
        await Completes(run);
        Assert.Single(tab.Reads);
        Assert.Equal(1, tab.Badges);

        tab.Picked = "Memory";
        await Completes(tab.Coordinator.RequestAsync(RefreshScope.VisibleTab));
        await Completes(tab.Coordinator.PollAsync());
        Assert.Single(tab.Reads);
        Assert.Equal(2, tab.Badges);

        var back = tab.Show();
        Assert.Equal("Memory", tab.Reads[1].Tab);
        tab.Reads[1].Gate.SetResult();
        await Completes(back);
        await Completes(tab.Show());
        Assert.Equal(2, tab.Reads.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShownAgainBeforeTheStoppedReadEnds_ReadsOnce(bool pickedAfter)
    {
        var tab = new HideableTab();
        var run = tab.Coordinator.RequestAsync(RefreshScope.Full);
        tab.Hide();
        var back = tab.Show();
        if (pickedAfter)
        {
            tab.Picked = "Waits";
            _ = tab.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        }

        Assert.Single(tab.Reads);
        tab.Reads[0].Gate.SetCanceled(TestContext.Current.CancellationToken);
        for (var turn = 0; tab.Reads.Count < 2 && turn < 1000; turn++) await Task.Yield();
        Assert.Equal(pickedAfter ? "Waits" : "Overview", tab.Reads[1].Tab);
        Assert.False(tab.Reads[1].Token.IsCancellationRequested);
        tab.Reads[1].Gate.SetResult();
        await Completes(back);
        await Completes(run);

        Assert.Equal(2, tab.Reads.Count);
        Assert.Equal(1, tab.Badges);
    }

    [Fact]
    public async Task ATabHiddenWithNoReadRunning_OrOnlyMoved_OwesNoRead()
    {
        var tab = new HideableTab();
        var run = tab.Coordinator.RequestAsync(RefreshScope.Full);

        /* A move to another parent: hidden and shown before the coordinator looks. */
        tab.Shown = false;
        await Completes(tab.Show());
        tab.Coordinator.StopTabReadIfHidden();
        Assert.False(tab.Reads[0].Token.IsCancellationRequested);
        tab.Reads[0].Gate.SetResult();
        await Completes(run);

        tab.Hide();
        await Completes(tab.Show());
        Assert.Single(tab.Reads);
    }

    /// <summary>#13886: a strip's read, still running after the pass that started it.</summary>
    [Fact]
    public async Task AStripRead_OutlivesANewerRequest_AndIsStoppedByHiding_WhichOwesOneLoad()
    {
        var tab = new HideableTab();
        var (gate, token) = (new TaskCompletionSource(), CancellationToken.None);
        var strip = tab.Coordinator.ReadBesideAsync(t =>
        {
            token = t;
            return gate.Task;
        });
        var run = tab.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        _ = tab.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        tab.Reads[0].Gate.SetCanceled(TestContext.Current.CancellationToken);
        for (var turn = 0; tab.Reads.Count < 2 && turn < 1000; turn++) await Task.Yield();
        tab.Reads[1].Gate.SetResult();
        await Completes(run);
        Assert.False(token.IsCancellationRequested, "a newer request leaves the strip's read alone");

        tab.Hide();
        Assert.True(token.IsCancellationRequested, "hiding stops it");
        gate.SetException(new InvalidOperationException("INTERRUPT Error: Interrupted!"));
        await Completes(strip);

        var back = tab.Show();
        tab.Reads[2].Gate.SetResult();
        await Completes(back);

        /* A drill-down starts its strip after the tab was hidden. */
        tab.Hide();
        var started = false;
        await Completes(tab.Coordinator.ReadBesideAsync(_ =>
        {
            started = true;
            return Task.CompletedTask;
        }));
        Assert.False(started);
        back = tab.Show();
        tab.Reads[3].Gate.SetResult();
        await Completes(back);
        tab.Hide();
        await Completes(tab.Show());
        Assert.Equal(4, tab.Reads.Count);
    }

    [Fact]
    public async Task AStoppedCoordinator_EndsItsRead_AndStartsNothing()
    {
        var tab = new HideableTab();
        var run = tab.Coordinator.PollAsync();
        _ = tab.Coordinator.RequestAsync(RefreshScope.VisibleTab);
        tab.Coordinator.Stop();
        tab.Hide();
        Assert.True(tab.Reads[0].Token.IsCancellationRequested);
        tab.Reads[0].Gate.SetCanceled(TestContext.Current.CancellationToken);
        await Completes(run);
        Assert.Empty(tab.LoadLines);

        await Completes(tab.Show());
        await Completes(tab.Coordinator.RequestAsync(RefreshScope.Full));
        await Completes(tab.Coordinator.PollAsync());
        Assert.Single(tab.Reads);
        Assert.Equal(0, tab.Badges);
    }

    /// <summary>#13891: a page whose panels load separately. A newer load of a panel stops the older one, and no other panel's.</summary>
    [Fact]
    public async Task APagesNewerRead_StopsTheOlderOfItsKey_AndOnlyThat()
    {
        var page = new Page();
        var older = page.Load("a");
        var other = page.Load("b");
        var newer = page.Load("a");
        Assert.Equal([true, false, false], page.Reads.Select(r => r.Token.IsCancellationRequested));

        /* The stop can surface as the driver's own exception, and the older read ends after the newer one began. */
        page.Reads[0].Gate.SetException(new InvalidOperationException("Interrupted!"));
        await Completes(older);
        page.Shown = false;
        Assert.True(page.PageReads.StopIfHidden());
        Assert.All(page.Reads, r => Assert.True(r.Token.IsCancellationRequested));
        page.Reads[1].Gate.SetResult();
        page.Reads[2].Gate.SetResult();
        await Completes(Task.WhenAll(other, newer));
    }

    /// <summary>#13891: the next show runs what was stopped, came due while hidden or ended with nothing to keep, once each, and no read that ended.</summary>
    [Fact]
    public async Task APageShownAgain_RunsEachOwedReadOnce_AndNoReadThatEnded()
    {
        var page = new Page();
        var ended = page.Load("ended");
        page.Reads[0].Gate.SetResult();
        await Completes(ended);
        var empty = page.Load("empty");
        page.PageReads.Owe("empty");
        page.Reads[1].Gate.SetResult();
        await Completes(empty);
        var stopped = page.Load("stopped");
        var answered = page.Load("answered");

        page.Shown = false;
        Assert.True(page.PageReads.StopIfHidden());
        Assert.False(page.PageReads.StopIfHidden());
        await Completes(page.Load("due"));
        page.PageReads.RunOwed();
        Assert.Equal(4, page.Reads.Count);

        page.Shown = true;
        _ = page.Load("answered");
        page.PageReads.RunOwed();
        page.PageReads.RunOwed();
        Assert.Equal(["answered", "due", "empty", "stopped"], page.Reads.Skip(4).Select(r => r.Key).Order(StringComparer.Ordinal));
        page.Reads.ForEach(r => r.Gate.TrySetResult());
        await Completes(Task.WhenAll(stopped, answered));

        /* A failure of a read that nothing stopped is the caller's. */
        var failed = page.Load("failed");
        page.Reads[^1].Gate.SetException(new InvalidOperationException("no such table"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => failed);
    }

    /// <summary>#13973: a page with sub-tabs. A load of a sub-tab that is not open is owed, opening one stops the reads of the one that was left, and
    /// each owed read runs once.</summary>
    [Fact]
    public async Task ASubTab_ReadsWhenItIsOpened_AndStopsWhenAnotherIsOpened()
    {
        var page = new Page { Open = "a" };
        void OpenSubTab(string name)
        {
            page.Open = name;
            page.PageReads.StopIfHidden();
            page.PageReads.RunOwed();
        }

        var left = page.Load("a1");
        _ = page.Load("b1");
        _ = page.Load("c1");
        Assert.Equal(["a1"], page.Reads.Select(r => r.Key));

        OpenSubTab("b");
        Assert.Equal(["a1", "b1"], page.Reads.Select(r => r.Key));
        Assert.Equal([true, false], page.Reads.Select(r => r.Token.IsCancellationRequested));
        page.Reads.ForEach(r => r.Gate.SetResult());
        await Completes(left);

        OpenSubTab("a");
        page.Reads[^1].Gate.SetResult();
        OpenSubTab("b");
        OpenSubTab("a");
        Assert.Equal(["a1", "b1", "a1"], page.Reads.Select(r => r.Key));
    }

    private sealed class Page
    {
        internal bool Shown = true;

        /// <summary>The first letter of the loads of the open sub-tab. Null: the page has none.</summary>
        internal string? Open;
        internal readonly List<(string Key, CancellationToken Token, TaskCompletionSource Gate)> Reads = [];
        internal readonly ShownPageReads PageReads;

        internal Page() => PageReads = new ShownPageReads(key => Shown && (Open is null || key.StartsWith(Open, StringComparison.Ordinal)));

        internal Task Load(string key) => PageReads.ReadAsync(key, token =>
        {
            var gate = new TaskCompletionSource();
            Reads.Add((key, token, gate));
            return gate.Task;
        }, () => Load(key));
    }
}
