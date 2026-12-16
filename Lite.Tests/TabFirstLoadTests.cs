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
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9232: a tab's first load writes ONE log line with its elapsed milliseconds, and a tab draws each panel as its own reads
/// land. WPF cannot run in the suite, so both decisions live in small helpers the server tab calls.
/// </summary>
public sealed class TabFirstLoadTests
{
    /// <summary>A clock the test moves by hand, one tick per millisecond.</summary>
    private sealed class HandClock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => 1000;
        public override long GetTimestamp() => _ticks;
        public void Advance(int ms) => _ticks += ms;
    }

    [Fact]
    public async Task TheFirstLoadOfATab_WritesOneLine_WithTheElapsedMilliseconds()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock);

        var result = await log.RunAsync("tab 2/0", "Queries > Performance Trends", () =>
        {
            clock.Advance(1234);
            return Task.FromResult(7);
        });

        Assert.Equal(7, result);
        var line = Assert.Single(lines);
        Assert.Equal("First load of Queries > Performance Trends: 1234 ms, first (before read 0 ms, read 1234 ms, read lock wait 0 ms over 0 connections, draw 0 ms)", line);
    }

    [Fact]
    public async Task ALaterLoadOfTheSameTab_WritesNothing_ButEachNewKeyWritesItsOwnLine()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock);

        for (var tick = 0; tick < 5; tick++)
        {
            await log.RunAsync("tab 2/0", "Trends", () => { clock.Advance(10); return Task.FromResult(0); });
        }

        Assert.Single(lines);

        await log.RunAsync("tab 2/1", "Active Queries", () => { clock.Advance(20); return Task.FromResult(0); });
        await log.RunAsync("tab 2/1", "Active Queries", () => { clock.Advance(20); return Task.FromResult(0); });

        Assert.Equal(2, lines.Count);
        Assert.StartsWith("First load of Active Queries: 20 ms, first (", lines[1]);
    }

    [Fact]
    public async Task ALoadANewerRequestAbandoned_IsNotAFirstOpen_SoItsReplayGetsTheLine()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock);

        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(5); return Task.FromResult(0); }, abandoned: () => true);
        Assert.Empty(lines);

        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(9); return Task.FromResult(0); }, abandoned: () => false);
        Assert.StartsWith("First load of CPU: 9 ms, first (", Assert.Single(lines));
    }

    [Fact]
    public async Task ALoadThatThrows_WritesNoLine_AndTheNextLoadIsStillTheFirst()
    {
        var lines = new List<string>();
        var log = new TabFirstLoad(lines.Add, new HandClock());

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            log.RunAsync<int>("tab 6", "File I/O", () => throw new InvalidOperationException("read failed")));
        Assert.Empty(lines);

        await log.RunAsync("tab 6", "File I/O", () => Task.FromResult(0));
        Assert.Single(lines);
    }

    [Fact]
    public async Task ANullKey_IsNotTracked()
    {
        var lines = new List<string>();
        var log = new TabFirstLoad(lines.Add, new HandClock());

        await log.RunAsync(null, "anything", () => Task.FromResult(0));

        Assert.Empty(lines);
    }

    [Fact]
    public async Task APanel_IsDrawnWhenItsOwnReadLands_WithoutWaitingForASlowerPanel()
    {
        var fast = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var slow = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var drawn = new List<string>();

        var all = Task.WhenAll(
            LandedPanels.DrawAsync(fast.Task, value => drawn.Add($"fast={value}")),
            LandedPanels.DrawAsync(slow.Task, value => drawn.Add($"slow={value}")));

        fast.SetResult(1);
        await TestWait.UntilAsync(() => drawn.Count == 1, "the tab to draw once", TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(["fast=1"], drawn);
        Assert.False(all.IsCompleted, "the slow panel's read is still running");

        slow.SetResult(2);
        await all.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(["fast=1", "slow=2"], drawn);
    }

    [Fact]
    public async Task APanelThatNeedsTwoReads_WaitsForBoth_AndDrawsOnceWithBothResults()
    {
        var chart = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var markers = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var drawn = new List<string>();

        var draw = LandedPanels.DrawAsync(chart.Task, markers.Task, (value, mark) => drawn.Add($"{value}/{mark}"));

        chart.SetResult(3);
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Empty(drawn);

        markers.SetResult("m");
        await draw.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(["3/m"], drawn);
    }

    private static long LockTicks(int ms) => Stopwatch.Frequency * ms / 1000;

    /// <summary>#9366: the total is the pick to the first drawn row, split into queued, before read, read and draw.</summary>
    [Fact]
    public async Task TheLine_TimesFromThePick_ToTheFirstDrawnRow_AndSplitsTheTimeBetween()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock, () => { clock.Advance(50); return Task.CompletedTask; });

        log.Pick("tab 2/4");
        clock.Advance(300);                         // queued behind another pass
        var passStarted = log.Timestamp();
        clock.Advance(200);                         // engine edition, data start, collector runs

        await log.RunAsync("tab 2/4", "Queries > Query Store by Duration", () =>
        {
            clock.Advance(1000);                    // the read
            ReadLockWaitTally.Current!.RecordAcquire(LockTicks(150));
            ReadLockWaitTally.Current!.RecordAcquire(LockTicks(250));
            TabFirstLoad.RowsHanded();              // the rows go to the grid, the render pass takes 50 ms
            clock.Advance(700);                     // the comparison and banner reads that follow are not the first row
            return Task.FromResult(0);
        }, passStartedAt: passStarted);

        Assert.Equal(
            "First load of Queries > Query Store by Duration: 1550 ms, first (queued 300 ms, before read 200 ms, read 1000 ms, read lock wait 400 ms over 2 connections, draw 50 ms)",
            Assert.Single(lines));
    }

    [Fact]
    public async Task ALoadThatNeverHandsItsRows_EndsItsReadAtTheEndOfTheLoad()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock, () => { clock.Advance(20); return Task.CompletedTask; });

        log.Pick("tab 4");
        clock.Advance(10);
        var passStarted = log.Timestamp();

        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(500); return Task.FromResult(0); }, passStartedAt: passStarted);

        Assert.Equal("First load of CPU: 530 ms, first (queued 10 ms, before read 0 ms, read 500 ms, read lock wait 0 ms over 0 connections, draw 20 ms)", Assert.Single(lines));
    }

    [Fact]
    public async Task ANewerPickOfTheSameTab_ReplacesTheStamp_SoTheNewerPickIsTheOneMeasured()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock);

        log.Pick("tab 2/4");
        clock.Advance(5000);
        log.Pick("tab 2/4");
        clock.Advance(100);

        await log.RunAsync("tab 2/4", "Query Store", () => { clock.Advance(10); return Task.FromResult(0); }, passStartedAt: log.Timestamp());

        Assert.StartsWith("First load of Query Store: 110 ms, first (queued 100 ms,", Assert.Single(lines));
    }

    [Fact]
    public async Task ASupersededPick_WritesNoLine_AndTheNewPicksLoadIsMeasuredFromItsOwnStamp()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(lines.Add, clock);

        log.Pick("tab 2/4");
        clock.Advance(100);
        var abandonedStart = log.Timestamp();
        log.Pick("tab 2/5");                        // the user moved on before the first load finished
        clock.Advance(40);
        await log.RunAsync("tab 2/4", "Query Store", () => { clock.Advance(900); return Task.FromResult(0); }, abandoned: () => true, passStartedAt: abandonedStart);
        Assert.Empty(lines);

        var secondStart = log.Timestamp();
        clock.Advance(15);
        await log.RunAsync("tab 2/5", "Plan Corrections", () => { clock.Advance(60); return Task.FromResult(0); }, passStartedAt: secondStart);

        Assert.Equal("First load of Plan Corrections: 1015 ms, first (queued 940 ms, before read 15 ms, read 60 ms, read lock wait 0 ms over 0 connections, draw 0 ms)", Assert.Single(lines));
    }

    private const string StoreLabel = "Queries > Query Store by Duration";

    /// <summary>The numbers a load line carries, in the order of its parts: total, queued, before read, read, read lock wait, connections, draw.</summary>
    private static long[] NumbersOf(string line) =>
        Regex.Matches(line, @"\d+").Select(m => long.Parse(m.Value, CultureInfo.InvariantCulture)).ToArray();

    /// <summary>The parts a load line carries with their numbers taken out, so a test compares which parts a line has and not how they are worded.</summary>
    private static string[] PartsOf(string line) =>
        line[(line.IndexOf('(') + 1)..line.LastIndexOf(')')].Split(", ").Select(part => Regex.Replace(part, @"\d+", "#")).ToArray();

    /// <summary>One load of <paramref name="key"/> the way the server tab runs it: picked, queued for 300 ms, 200 ms of steps, a 1000 ms read
    /// with two connections that waited 400 ms for the read lock, a 50 ms draw, then 700 ms more of comparison and banner reads.</summary>
    private static async Task RunLoadAsync(TabFirstLoad log, HandClock clock, string key, LoadStarter? picked, Func<bool>? abandoned = null)
    {
        if (picked is { } starter)
        {
            log.Pick(key, starter);
        }

        clock.Advance(300);
        var passStarted = log.Timestamp();
        clock.Advance(200);
        await log.RunAsync(key, StoreLabel, () =>
        {
            clock.Advance(1000);
            /* A load nobody picked (the timer's tick) runs outside a tally and a mark, the way the server tab runs it. */
            ReadLockWaitTally.Current?.RecordAcquire(LockTicks(150));
            ReadLockWaitTally.Current?.RecordAcquire(LockTicks(250));
            TabFirstLoad.RowsHanded();
            clock.Advance(700);
            return Task.FromResult(0);
        }, abandoned, passStarted);
    }

    private static TabFirstLoad NewLog(List<string> lines, HandClock clock) =>
        new(lines.Add, clock, () => { clock.Advance(50); return Task.CompletedTask; });

    /// <summary>#11757: a Refresh after the first load is a load the user started, so it writes the same parts the first load does and names the Refresh.</summary>
    [Fact]
    public async Task ARefreshAfterTheFirstLoad_WritesALine_WithEveryPartTheFirstLoadHas_AndSaysItWasARefresh()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.Refresh);

        Assert.Equal(2, lines.Count);
        Assert.Equal(PartsOf(lines[0]), PartsOf(lines[1]));
        Assert.Equal(new long[] { 1550, 300, 200, 1000, 400, 2, 50 }, NumbersOf(lines[1]));
        Assert.Contains(TabFirstLoad.Words(LoadStarter.Refresh), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.RangePick), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.TabPick), lines[1]);
    }

    /// <summary>#11757: a range pick, on the toolbar or on a strip, is a load the user started and names itself a range pick.</summary>
    [Fact]
    public async Task ARangePickAfterTheFirstLoad_WritesALine_AndSaysItWasAPick()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.RangePick);

        Assert.Equal(2, lines.Count);
        Assert.Equal(PartsOf(lines[0]), PartsOf(lines[1]));
        Assert.Equal(new long[] { 1550, 300, 200, 1000, 400, 2, 50 }, NumbersOf(lines[1]));
        Assert.Contains(TabFirstLoad.Words(LoadStarter.RangePick), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.Refresh), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.TabPick), lines[1]);
    }

    /// <summary>#11757: a tab or sub-tab picked after its first load is a load the user started too.</summary>
    [Fact]
    public async Task ATabPickAfterTheFirstLoad_WritesALine_AndSaysItWasATabPick()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);

        Assert.Equal(2, lines.Count);
        Assert.Equal(PartsOf(lines[0]), PartsOf(lines[1]));
        Assert.Contains(TabFirstLoad.Words(LoadStarter.TabPick), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.Refresh), lines[1]);
        Assert.DoesNotContain(TabFirstLoad.Words(LoadStarter.RangePick), lines[1]);
    }

    /// <summary>#11757: the timer's tick picks nothing, so an open tab writes no line a minute, and a pick that was written is not written again.</summary>
    [Fact]
    public async Task ATimerTick_WritesNothing_AndAWrittenPickIsNotWrittenAgain()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.Refresh);
        Assert.Equal(2, lines.Count);

        for (var tick = 0; tick < 5; tick++)
        {
            clock.Advance(60_000);
            await RunLoadAsync(log, clock, "tab 2/4", picked: null);
        }

        Assert.Equal(2, lines.Count);
    }

    /// <summary>#11757: a tick that completes a load while the user's Refresh is still pending neither takes the stamp nor writes a line, so the
    /// user's own load writes the Refresh line, measured from the stamp.</summary>
    [Fact]
    public async Task ATimerTickDuringAPendingRefresh_LeavesTheStampToTheUsersOwnLoad()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        Assert.Single(lines);

        log.Pick("tab 2/4", LoadStarter.Refresh);
        clock.Advance(100);
        var tickStarted = log.Timestamp();
        clock.Advance(50);
        await log.RunAsync("tab 2/4", StoreLabel, () =>
        {
            clock.Advance(400);
            TabFirstLoad.RowsHanded();
            return Task.FromResult(0);
        }, passStartedAt: tickStarted, timerPass: true);
        Assert.Single(lines);

        clock.Advance(20);
        var userStarted = log.Timestamp();
        clock.Advance(30);
        await log.RunAsync("tab 2/4", StoreLabel, () =>
        {
            clock.Advance(600);
            TabFirstLoad.RowsHanded();
            return Task.FromResult(0);
        }, passStartedAt: userStarted);

        Assert.Equal(2, lines.Count);
        Assert.Contains(TabFirstLoad.Words(LoadStarter.Refresh), lines[1]);
        Assert.Equal(new long[] { 1250, 570, 30, 600, 0, 0, 50 }, NumbersOf(lines[1]));
    }

    /// <summary>#11757: a load a newer request abandoned writes nothing, and its replay, which carries the same pick, is the one that writes.</summary>
    [Fact]
    public async Task AnAbandonedRefresh_WritesNothing_AndItsReplayWritesTheLine()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        Assert.Single(lines);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.Refresh, abandoned: () => true);
        Assert.Single(lines);

        await RunLoadAsync(log, clock, "tab 2/4", picked: null, abandoned: () => false);
        Assert.Equal(2, lines.Count);
        Assert.Contains(TabFirstLoad.Words(LoadStarter.Refresh), lines[1]);
    }

    /// <summary>#11757: the first load keeps its own line, written once, and the loads the user starts after it are lines of their own.</summary>
    [Fact]
    public async Task TheFirstLoad_StillWritesItsFirstLoadLine_Once_WhateverTheUserStartsAfterIt()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.Refresh);
        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.RangePick);

        Assert.Equal(3, lines.Count);
        Assert.StartsWith($"First load of {StoreLabel}: ", lines[0], StringComparison.Ordinal);
        Assert.Single(lines, line => line.StartsWith("First load of ", StringComparison.Ordinal));
    }

    /// <summary>#11757: a Refresh whose read threw writes no line and leaves no pick behind, so the timer's next tick is not measured from it.</summary>
    [Fact]
    public async Task ARefreshThatThrows_LeavesNoPickBehind_SoTheNextTickWritesNothing()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await RunLoadAsync(log, clock, "tab 2/4", LoadStarter.TabPick);
        log.Pick("tab 2/4", LoadStarter.Refresh);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            log.RunAsync<int>("tab 2/4", StoreLabel, () => throw new InvalidOperationException("read failed")));
        Assert.Single(lines);

        clock.Advance(60_000);
        await RunLoadAsync(log, clock, "tab 2/4", picked: null);

        Assert.Single(lines);
    }

    /// <summary>#11757: the picker's note is read after the tab's load, so the tab's rows never wait for the archive read behind it.</summary>
    [Fact]
    public async Task ThePassReadsThePickersNote_AfterTheTabsLoad_NeverBeforeIt()
    {
        var order = new List<string>();

        var result = await ServerTab.ReadTabThenAsync(
            async () => { order.Add("tab starts"); await Task.Yield(); order.Add("tab ends"); return 7; },
            async () => { order.Add("note"); await Task.Yield(); },
            TestContext.Current.CancellationToken);

        Assert.Equal(7, result);
        Assert.Equal(["tab starts", "tab ends", "note"], order);
    }

    /// <summary>#11757: Query Store by Duration reads none of what the Refresh button re-collects, so its read starts while the re-collection
    /// runs, and the Refresh ends only when both have.</summary>
    [Fact]
    public async Task ARefresh_OfATabThatReadsNoneOfTheRecollected_StartsItsReadWhileTheRecollectionRuns()
    {
        var order = new List<string>();
        var recollected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var passStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var refresh = ServerTab.RecollectAlongsideAsync(
            async () => { order.Add("recollect starts"); await recollected.Task; order.Add("recollect ends"); },
            () => { order.Add("pass"); passStarted.SetResult(); return Task.CompletedTask; },
            passReadsRecollected: false);

        await passStarted.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.Current.CancellationToken);
        Assert.False(refresh.IsCompleted, "the Refresh is not over while the re-collection runs");
        Assert.Equal(["recollect starts", "pass"], order);

        recollected.SetResult();
        await refresh.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(["recollect starts", "pass", "recollect ends"], order);
    }

    /// <summary>#11757: a tab that does read the re-collected tables (the configuration tabs, the server facts) is read after the re-collection.</summary>
    [Fact]
    public async Task ARefresh_OfATabThatReadsTheRecollected_ReadsAfterTheRecollectionEnds()
    {
        var order = new List<string>();
        var recollected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var refresh = ServerTab.RecollectAlongsideAsync(
            async () => { order.Add("recollect starts"); await recollected.Task; order.Add("recollect ends"); },
            () => { order.Add("pass"); return Task.CompletedTask; },
            passReadsRecollected: true);

        Assert.False(refresh.IsCompleted);
        Assert.Equal(["recollect starts"], order);

        recollected.SetResult();
        await refresh.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(["recollect starts", "recollect ends", "pass"], order);
    }

    /// <summary>#11757: a pass a newer request superseded leaves the note to its replay, and still hands back what its tab read.</summary>
    [Fact]
    public async Task ASupersededPass_SkipsThePickersNote_ButStillReturnsTheTabsResult()
    {
        using var superseded = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var noteRan = false;

        var result = await ServerTab.ReadTabThenAsync(
            async () => { await superseded.CancelAsync(); return 3; },
            () => { noteRan = true; return Task.CompletedTask; },
            superseded.Token);

        Assert.Equal(3, result);
        Assert.False(noteRan);
    }

    [Fact]
    public async Task ASupersededQueryStoreByDurationPass_StopsAfterTheStageItWasSupersededIn_AndStartsNoLaterStage()
    {
        /* #11757: the pass's token is checked after the grid read and before each later stage. A token that fires during a stage lets that stage
           finish and starts none after it, so the pass hands no rows, starts no strip and reads no comparison or banner for a newer request. */
        async Task<string[]> RunAsync(string? supersededIn)
        {
            using var pass = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            var order = new List<string>();
            void Stage(string name)
            {
                order.Add(name);
                if (name == supersededIn)
                {
                    pass.Cancel();
                }
            }

            await ServerTab.RunQueryStoreByDurationStagesAsync(
                () => { Stage("grid"); return Task.FromResult(7); },
                _ => Stage("rows"),
                () => Stage("strip"),
                () => { Stage("comparison"); return Task.CompletedTask; },
                () => { Stage("banner"); return Task.CompletedTask; },
                pass.Token);
            return order.ToArray();
        }

        Assert.Equal(["grid", "rows", "strip", "comparison", "banner"], await RunAsync(null));
        Assert.Equal(["grid"], await RunAsync("grid"));
        Assert.Equal(["grid", "rows"], await RunAsync("rows"));
        Assert.Equal(["grid", "rows", "strip"], await RunAsync("strip"));
        Assert.Equal(["grid", "rows", "strip", "comparison"], await RunAsync("comparison"));
    }

    /// <summary>#11757: a read that waited at the tab's Query Store read gate says so in its own part, and the wait is not counted as read time.</summary>
    [Fact]
    public async Task ALoadWhoseReadWaitedAtTheQueryStoreGate_ReportsTheWaitInItsOwnPart_NotInTheRead()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        log.Pick("tab 2/4", LoadStarter.Refresh);
        clock.Advance(300);
        var passStarted = log.Timestamp();
        await log.RunAsync("tab 2/4", StoreLabel, () =>
        {
            clock.Advance(1000);
            ReadLockWaitTally.Current!.RecordGateWait(LockTicks(600));
            TabFirstLoad.RowsHanded();
            return Task.FromResult(0);
        }, passStartedAt: passStarted);

        /* total, queued, before read, read, read lock wait, connections, gate wait, draw: the 1000 ms between the pick's pass start and the
           handed rows is 600 ms at the gate and 400 ms of read. */
        var gated = NumbersOf(Assert.Single(lines));
        Assert.Equal(new long[] { 1350, 300, 0, 400, 0, 0, 600, 50 }, gated);
        Assert.Equal(1000, gated[3] + gated[6]);

        /* A load whose read took no gate has no gate part: the same line the tab wrote before. */
        await RunLoadAsync(log, clock, "tab 3/4", LoadStarter.TabPick);
        Assert.Equal(new long[] { 1550, 300, 200, 1000, 400, 2, 50 }, NumbersOf(lines[^1]));
    }

    [Fact]
    public async Task ARowsHandedCall_OutsideAFirstLoad_DoesNothing()
    {
        var log = new TabFirstLoad(_ => { }, new HandClock());
        await log.RunAsync("tab 4", "CPU", () => Task.FromResult(0));

        TabFirstLoad.RowsHanded();
    }

    /// <summary>#11847: a switch under 500 ms goes to the quick (Debug) sink, and one at or over it goes to the Info sink, so the log stays small.</summary>
    [Fact]
    public async Task ATabSwitch_UnderTheThreshold_IsWrittenAtDebug_AndOneOverIt_AtInfo()
    {
        var info = new List<string>();
        var debug = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(info.Add, clock, writeQuick: debug.Add);

        await log.RunAsync("tab 1", "Wait Stats", () => { clock.Advance(499); return Task.FromResult(0); });
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(500); return Task.FromResult(0); });

        Assert.Equal("First load of Wait Stats: 499 ms, first (before read 0 ms, read 499 ms, read lock wait 0 ms over 0 connections, draw 0 ms)", Assert.Single(debug));
        Assert.StartsWith("First load of CPU: 500 ms", Assert.Single(info), StringComparison.Ordinal);
    }

    /// <summary>#11847: every switch the user starts writes a line, the first open of a key marked <c>first</c> and each later one <c>repeat</c>, and
    /// the timer's poll writes none. A repeat under the threshold goes to the quick sink, so the Info log stays small.</summary>
    [Fact]
    public async Task EveryPickOfATab_WritesALine_TheFirstMarkedFirstAndTheRestRepeat_AndATimerPollWritesNone()
    {
        var info = new List<string>();
        var debug = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(info.Add, clock, writeQuick: debug.Add);

        log.Pick("tab 4", LoadStarter.TabPick);
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(800); return Task.FromResult(0); });
        log.Pick("tab 4", LoadStarter.TabPick);
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(40); return Task.FromResult(0); });
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(40); return Task.FromResult(0); }, timerPass: true);
        log.Pick("tab 4", LoadStarter.TabPick);
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(900); return Task.FromResult(0); });

        Assert.Equal(new[]
        {
            "First load of CPU: 800 ms, first (queued 0 ms, before read 0 ms, read 800 ms, read lock wait 0 ms over 0 connections, draw 0 ms)",
            "Tab pick load of CPU: 900 ms, repeat (queued 0 ms, before read 0 ms, read 900 ms, read lock wait 0 ms over 0 connections, draw 0 ms)",
        }, info);
        Assert.Equal("Tab pick load of CPU: 40 ms, repeat (queued 0 ms, before read 0 ms, read 40 ms, read lock wait 0 ms over 0 connections, draw 0 ms)", Assert.Single(debug));
    }

    /// <summary>#11847: a load a newer request superseded never painted, and its line says so with the waits its reads had tallied.</summary>
    [Fact]
    public async Task ASupersededSwitch_WritesALine_NamingTheOutcome_AndTheWaitsItHad()
    {
        var info = new List<string>();
        var debug = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(info.Add, clock, () => { clock.Advance(50); return Task.CompletedTask; }, debug.Add, logUnpainted: true);

        log.Pick("tab 2/4", LoadStarter.TabPick);
        clock.Advance(100);
        var passStarted = log.Timestamp();
        await log.RunAsync("tab 2/4", StoreLabel, () =>
        {
            clock.Advance(900);
            ReadLockWaitTally.Current!.RecordAcquire(LockTicks(300));
            ReadLockWaitTally.Current!.RecordSlotWait(LockTicks(200));
            return Task.FromResult(0);
        }, abandoned: () => true, passStartedAt: passStarted);

        Assert.Empty(debug);
        Assert.Equal(
            "First load of Queries > Query Store by Duration: superseded after 1050 ms, not painted, first (queued 100 ms, read lock wait 300 ms over 1 connections, archive slot wait 200 ms)",
            Assert.Single(info));

        /* The pick's stamp stays for the replay, which paints and writes the first load. */
        await RunLoadAsync(log, clock, "tab 2/4", picked: null);
        Assert.Equal(2, info.Count);
        Assert.StartsWith("First load of", info[1], StringComparison.Ordinal);
    }

    /// <summary>#11847: a load a token cancelled (it throws) writes a cancelled line, and the exception still reaches the caller.</summary>
    [Fact]
    public async Task ACancelledSwitch_WritesACancelledLine_AndStillThrows()
    {
        var info = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(info.Add, clock, logUnpainted: true);

        await Assert.ThrowsAsync<OperationCanceledException>(() => log.RunAsync<int>("tab 4", "CPU", () =>
        {
            clock.Advance(700);
            throw new OperationCanceledException();
        }));

        Assert.Equal("First load of CPU: cancelled after 700 ms, not painted, first (read lock wait 0 ms over 0 connections)", Assert.Single(info));
    }

    /// <summary>
    /// #11847: a repeat load a read stop cancelled keeps the user's pick, so the replay writes the repeat line the user waited for. A load
    /// that threw for another reason still forgets it.
    /// </summary>
    [Fact]
    public async Task ACancelledRepeatSwitch_KeepsItsPick_ForTheReplay_AndAFailedOneForgetsIt()
    {
        var info = new List<string>();
        var clock = new HandClock();
        var log = new TabFirstLoad(info.Add, clock, () => { clock.Advance(50); return Task.CompletedTask; }, logUnpainted: true);
        await RunLoadAsync(log, clock, "tab 4", picked: null);
        info.Clear();

        log.Pick("tab 4", LoadStarter.TabPick);
        await Assert.ThrowsAsync<OperationCanceledException>(() => log.RunAsync<int>("tab 4", "CPU", () => throw new OperationCanceledException()));
        Assert.Contains("cancelled after", Assert.Single(info), StringComparison.Ordinal);
        await RunLoadAsync(log, clock, "tab 4", picked: null);
        Assert.Equal(2, info.Count);
        Assert.Contains(", repeat (", info[1], StringComparison.Ordinal);

        info.Clear();
        log.Pick("tab 4", LoadStarter.TabPick);
        await Assert.ThrowsAsync<InvalidOperationException>(() => log.RunAsync<int>("tab 4", "CPU", () => throw new InvalidOperationException("failed")));
        await RunLoadAsync(log, clock, "tab 4", picked: null);
        Assert.Empty(info);
    }

    /// <summary>#11847: the unpainted line is opt-in, so a host that does not ask for it writes what it wrote before.</summary>
    [Fact]
    public async Task ASupersededSwitch_WritesNothing_WhenTheHostDidNotAskForUnpaintedLines()
    {
        var info = new List<string>();
        var log = new TabFirstLoad(info.Add, new HandClock());

        await log.RunAsync("tab 4", "CPU", () => Task.FromResult(0), abandoned: () => true);

        Assert.Empty(info);
    }

    /// <summary>#11847: a load whose reads took archive slots names the wait for them as its own part, apart from the read lock wait.</summary>
    [Fact]
    public async Task APaintedSwitch_NamesTheArchiveSlotWait_AndATabWithNoSlotReadsHasNoSuchPart()
    {
        var lines = new List<string>();
        var clock = new HandClock();
        var log = NewLog(lines, clock);

        await log.RunAsync("tab 2/0", "Queries > Active", () =>
        {
            clock.Advance(1000);
            ReadLockWaitTally.Current!.RecordSlotWait(LockTicks(250));
            ReadLockWaitTally.Current!.RecordSlotWait(LockTicks(150));
            return Task.FromResult(0);
        });
        await log.RunAsync("tab 4", "CPU", () => { clock.Advance(10); return Task.FromResult(0); });

        Assert.Contains("read lock wait 0 ms over 0 connections, archive slot wait 400 ms, draw 50 ms)", lines[0], StringComparison.Ordinal);
        Assert.DoesNotContain("archive slot", lines[1], StringComparison.Ordinal);
    }

    /// <summary>#11847: the archive limiter adds the wait for a slot to the open tally, queued or not, so a tab switch can report it.</summary>
    [Fact]
    public async Task TheArchiveLimiter_RecordsEachSlotWait_OnTheOpenTally()
    {
        var limiter = new PerformanceMonitorLite.Services.ArchiveReadLimiter(1);
        using var tally = ReadLockWaitTally.Begin();

        using (await limiter.EnterAsync(TestContext.Current.CancellationToken))
        {
        }

        var held = await limiter.EnterAsync(TestContext.Current.CancellationToken);
        var queued = limiter.EnterAsync(TestContext.Current.CancellationToken);
        Assert.False(queued.IsCompleted);
        held.Dispose();
        (await queued).Dispose();

        Assert.Equal(3, tally.SlotReads);
        Assert.True(tally.SlotWait >= TimeSpan.Zero);
        Assert.Equal(TimeSpan.Zero, tally.LockWait);
    }
}
