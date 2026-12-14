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
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9993: an hourly builder of <c>query_stats</c> whose tick leaves work behind gets further ticks in the same hour
/// (<see cref="HourlyBuilderCatchUp"/>). The builders, the step writer and the clock are fakes, so every case is decided by what the fakes
/// report and never by elapsed time.
/// </summary>
public sealed class HourlyBuilderCatchUpTests
{
    private static readonly DateTime Start = new(2026, 3, 4, 10, 0, 30, DateTimeKind.Utc);

    private sealed record Row(string Step, StorePassSteps.StepCounts? Counts, Exception? Failure);

    /// <summary>Stands in for the pass step recorder: runs the body, keeps the row, and hands a failure on to the caller as the recorder does.</summary>
    private sealed class Steps
    {
        private readonly List<Row> _rows = new();

        public IReadOnlyList<Row> Rows
        {
            get
            {
                lock (_rows)
                {
                    return _rows.ToArray();
                }
            }
        }

        public async Task WriteAsync(string step, Func<Task<StorePassSteps.StepCounts>> body)
        {
            try
            {
                var counts = await body();
                Add(new Row(step, counts, null));
            }
            catch (Exception ex)
            {
                Add(new Row(step, null, ex));
                throw;
            }
        }

        private void Add(Row row)
        {
            lock (_rows)
            {
                _rows.Add(row);
            }
        }
    }

    /// <summary>A builder whose ticks are scripted, and which records every call and how many ticks ran at once across all fakes of one test.</summary>
    private sealed class FakeBuilder
    {
        private readonly Func<int, CancellationToken, Task<HourlyBuilderCatchUp.TickOutcome>> _tick;
        private readonly Overlap _overlap;
        private readonly List<string> _order;

        public FakeBuilder(string step, Overlap overlap, List<string> order, Func<int, CancellationToken, Task<HourlyBuilderCatchUp.TickOutcome>> tick)
        {
            _tick = tick;
            _overlap = overlap;
            _order = order;
            Builder = new HourlyBuilderCatchUp.Builder(step, RunAsync);
        }

        public HourlyBuilderCatchUp.Builder Builder { get; }

        public int Calls { get; private set; }

        private async Task<HourlyBuilderCatchUp.TickOutcome> RunAsync(CancellationToken cancellationToken)
        {
            var call = ++Calls;
            lock (_order)
            {
                _order.Add(Builder.Step);
            }

            _overlap.Enter();
            try
            {
                return await _tick(call, cancellationToken);
            }
            finally
            {
                _overlap.Leave();
            }
        }
    }

    private sealed class Overlap
    {
        private readonly object _lock = new();
        private int _running;
        private int _most;

        public int Most
        {
            get
            {
                lock (_lock)
                {
                    return _most;
                }
            }
        }

        public void Enter()
        {
            lock (_lock)
            {
                _running++;
                _most = Math.Max(_most, _running);
            }
        }

        public void Leave()
        {
            lock (_lock)
            {
                _running--;
            }
        }
    }

    private static string Joined(IEnumerable<string> steps) => string.Join(",", steps);

    private static HourlyBuilderCatchUp.TickOutcome Outcome(bool behind, string? detail = null) =>
        new(new StorePassSteps.StepCounts(Built: 1, Detail: detail), behind);

    private static Task<HourlyBuilderCatchUp.TickOutcome> Done(bool behind, string? detail = null) => Task.FromResult(Outcome(behind, detail));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task ABuilderWhoseTickLeftWorkBehind_GetsFurtherTicks_AndNoMoreOnceItReportsCaughtUp()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        /* The hourly tick (call 1) and two catch-up ticks leave work behind, and the fourth tick catches up. */
        var heatmap = new FakeBuilder("heatmap", new Overlap(), order, (call, _) => Done(behind: call < 4));

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        Assert.True(catchUp.Wanted);

        var result = await catchUp.RunCatchUpAsync([heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);

        Assert.Equal(3, result.Ticks);
        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.CaughtUp, result.End);
        Assert.Empty(result.StillBehind);
        Assert.Equal(4, heatmap.Calls);
        Assert.Equal(4, steps.Rows.Count(r => r.Step == "heatmap" && r.Counts is not null));
        Assert.False(catchUp.Wanted);

        var again = await catchUp.RunCatchUpAsync([heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);
        Assert.Equal(0, again.Ticks);
        Assert.Equal(4, heatmap.Calls);
    }

    [Fact]
    public async Task TwoBuildersBehind_TakeTheirTicksInTurn_AndTheOneThatCatchesUpFirstLeavesTheOtherItsTicks()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var overlap = new Overlap();
        var host = new FakeBuilder("host", overlap, order, (call, _) => Done(behind: call < 3));
        var heatmap = new FakeBuilder("heatmap", overlap, order, (call, _) => Done(behind: call < 4));

        await catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var result = await catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);

        Assert.Equal("host,heatmap,host,heatmap,host,heatmap,heatmap", Joined(order));
        Assert.Equal(5, result.Ticks);
        Assert.Equal(1, overlap.Most);
    }

    [Fact]
    public async Task TheBudgetStopsTheRun_AndTheLastTickOfABuilderStillBehindSaysSoInItsRow()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var now = Start;
        /* Every tick leaves work behind and moves the clock four minutes on, against a budget that ends ten minutes in. */
        var heatmap = new FakeBuilder("heatmap", new Overlap(), new List<string>(), (call, _) =>
        {
            if (call > 1)
            {
                now = now.AddMinutes(4);
            }

            return Done(behind: true, detail: "7 left for the next tick");
        });

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var result = await catchUp.RunCatchUpAsync([heatmap.Builder], steps.WriteAsync, () => now, Start.AddMinutes(10), NullLogger.Instance, Ct);

        Assert.Equal(3, result.Ticks);
        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.BudgetEnded, result.End);
        Assert.Equal("heatmap", Joined(result.StillBehind));
        Assert.Equal(4, heatmap.Calls);

        var details = steps.Rows.Select(r => r.Counts!.Value.Detail!).ToArray();
        Assert.Equal(4, details.Length);
        Assert.All(details[..3], d => Assert.DoesNotContain(HourlyBuilderCatchUp.BudgetEndedDetail, d, StringComparison.Ordinal));
        Assert.Contains(HourlyBuilderCatchUp.BudgetEndedDetail, details[3], StringComparison.Ordinal);
        Assert.Contains("7 left for the next tick", details[3], StringComparison.Ordinal);
        Assert.False(catchUp.Wanted);
    }

    [Fact]
    public async Task ARunThatStartsAfterTheBudgetHasEnded_RunsNoTick()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var heatmap = new FakeBuilder("heatmap", new Overlap(), new List<string>(), (_, _) => Done(behind: true));

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var result = await catchUp.RunCatchUpAsync([heatmap.Builder], steps.WriteAsync, () => Start.AddMinutes(11), Start.AddMinutes(10), NullLogger.Instance, Ct);

        Assert.Equal(0, result.Ticks);
        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.BudgetEnded, result.End);
        Assert.Equal(1, heatmap.Calls);
    }

    [Fact]
    public async Task WhileACatchUpTickIsHeld_TheHourlyTickStartsNoBuilder_RecordsItsTickAsSkipped_AndDoesNotWait()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var overlap = new Overlap();
        var held = new TaskCompletionSource<HourlyBuilderCatchUp.TickOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var catchUpTickStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heatmap = new FakeBuilder("heatmap", overlap, order, (call, _) =>
        {
            if (call == 1)
            {
                return Done(behind: true);
            }

            catchUpTickStarted.TrySetResult();
            return held.Task;
        });
        var host = new FakeBuilder("host", overlap, order, (_, _) => Done(behind: false));

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var run = catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);
        await catchUpTickStarted.Task.WaitAsync(Ct);

        /* The next hourly tick asks both builders to start while the catch-up tick is held. */
        await catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);

        Assert.Equal(0, host.Calls);
        Assert.Equal(2, heatmap.Calls);
        var skipped = steps.Rows.Where(r => r.Counts is { Skipped: true }).ToArray();
        Assert.Equal("host,heatmap", Joined(skipped.Select(r => r.Step)));
        Assert.All(skipped, r => Assert.Equal(HourlyBuilderCatchUp.BusyDetail, r.Counts!.Value.Detail));

        held.SetResult(Outcome(behind: false));
        var result = await run;
        Assert.Equal(1, result.Ticks);
        Assert.Equal(1, overlap.Most);

        /* The skipped builders count as behind, so a run follows the hourly tick that skipped them. */
        Assert.True(catchUp.Wanted);
        var next = await catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);
        Assert.Equal(2, next.Ticks);
        Assert.Equal(1, host.Calls);
        Assert.Equal(1, overlap.Most);
    }

    [Fact]
    public async Task WhileTheHourlyTickOfOneBuilderIsHeld_ACatchUpRunStartsNoTick_AndEnds()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var overlap = new Overlap();
        var held = new TaskCompletionSource<HourlyBuilderCatchUp.TickOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var hostStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heatmap = new FakeBuilder("heatmap", overlap, order, (_, _) => Done(behind: true));
        var host = new FakeBuilder("host", overlap, order, (_, _) =>
        {
            hostStarted.TrySetResult();
            return held.Task;
        });

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var hourly = catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        await hostStarted.Task.WaitAsync(Ct);

        var result = await catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);

        Assert.Equal(0, result.Ticks);
        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.HourlyTickRunning, result.End);
        Assert.Equal("heatmap", Joined(result.StillBehind));
        Assert.Equal(1, heatmap.Calls);

        held.SetResult(Outcome(behind: false));
        await hourly;
        Assert.Equal(1, overlap.Most);
    }

    [Fact]
    public async Task ABuilderWhoseCatchUpTickThrows_LeavesTheRun_AndTheOtherBuilderKeepsItsTicks()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var overlap = new Overlap();
        var host = new FakeBuilder("host", overlap, order, (call, _) =>
            call == 1 ? Done(behind: true) : Task.FromException<HourlyBuilderCatchUp.TickOutcome>(new InvalidOperationException("the store went away")));
        var heatmap = new FakeBuilder("heatmap", overlap, order, (call, _) => Done(behind: call < 3));

        await catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        var result = await catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);

        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.CaughtUp, result.End);
        Assert.Equal(2, host.Calls);
        Assert.Equal(3, heatmap.Calls);
        Assert.Single(steps.Rows, r => r.Step == "host" && r.Failure is InvalidOperationException);
        Assert.Equal(3, steps.Rows.Count(r => r.Step == "heatmap" && r.Counts is not null));
        Assert.False(catchUp.Wanted);
    }

    [Fact]
    public async Task AnHourlyTickThatThrows_GoesOnToItsCaller_AndLeavesTheGateOpenForTheNextBuilder()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var host = new FakeBuilder("host", new Overlap(), order, (_, _) => Task.FromException<HourlyBuilderCatchUp.TickOutcome>(new InvalidOperationException("boom")));
        var heatmap = new FakeBuilder("heatmap", new Overlap(), order, (_, _) => Done(behind: false));

        await Assert.ThrowsAsync<InvalidOperationException>(() => catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct));
        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);

        Assert.Equal(1, heatmap.Calls);
        Assert.DoesNotContain(steps.Rows, r => r.Counts is { Skipped: true });
        Assert.False(catchUp.Wanted);
    }

    [Fact]
    public async Task Cancellation_EndsTheRun_AndNoFurtherTickStarts()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var heatmap = new FakeBuilder("heatmap", new Overlap(), new List<string>(), (call, token) =>
        {
            if (call == 3)
            {
                stopping.Cancel();
                token.ThrowIfCancellationRequested();
            }

            return Done(behind: true);
        });

        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, stopping.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => catchUp.RunCatchUpAsync([heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, stopping.Token));

        Assert.Equal(3, heatmap.Calls);

        /* The cancelled tick released the gate, so a tick asked for afterwards is not recorded as skipped. */
        var host = new FakeBuilder("host", new Overlap(), new List<string>(), (_, _) => Done(behind: false));
        await catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        Assert.Equal(1, host.Calls);
    }

    [Fact]
    public async Task AnHourlyTickThatLeftNothingBehind_AsksForNoCatchUp_AndARunStartsNoTick()
    {
        var catchUp = new HourlyBuilderCatchUp();
        var steps = new Steps();
        var order = new List<string>();
        var host = new FakeBuilder("host", new Overlap(), order, (_, _) => Done(behind: false));
        var heatmap = new FakeBuilder("heatmap", new Overlap(), order, (_, _) => Done(behind: false));

        await catchUp.RunHourlyTickAsync(host.Builder, steps.WriteAsync, Ct);
        await catchUp.RunHourlyTickAsync(heatmap.Builder, steps.WriteAsync, Ct);
        Assert.False(catchUp.Wanted);

        var result = await catchUp.RunCatchUpAsync([host.Builder, heatmap.Builder], steps.WriteAsync, () => Start, Start.AddMinutes(30), NullLogger.Instance, Ct);

        Assert.Equal(0, result.Ticks);
        Assert.Equal(HourlyBuilderCatchUp.CatchUpEnd.CaughtUp, result.End);
        Assert.Equal("host,heatmap", Joined(order));
    }

    [Theory]
    /* Stopped at its time cap with planned hours not started. */
    [InlineData(5, 0, 3, 36, true)]
    /* A full plan, all of it built: the plan lists no hour past its cap, so more may wait behind it. */
    [InlineData(36, 0, 0, 36, true)]
    [InlineData(30, 6, 0, 36, true)]
    /* A plan under its cap, all of it started: nothing is left. */
    [InlineData(4, 0, 0, 36, false)]
    [InlineData(0, 0, 0, 36, false)]
    /* Nothing built: the hours failed or the time went elsewhere, and repeating the tick at once would repeat that. */
    [InlineData(0, 0, 36, 36, false)]
    [InlineData(0, 3, 2, 36, false)]
    public void ATickLeftWorkBehind_WhenItBuiltSomethingAndItsPlanWasCutOrFull(int built, int failed, int deferred, int planCap, bool expected) =>
        Assert.Equal(expected, HourlyBuilderCatchUp.LeftWorkBehind(built, failed, deferred, planCap));

    private static DarlingWorker MakeWorker() =>
        new(
            NullLogger<DarlingWorker>.Instance,
            NullLoggerFactory.Instance,
            new McpRuntimeState(),
            new WebRuntimeState(),
            new MonitoredServerRegistryState(),
            new CollectorRuntimeState(),
            new WebTlsCertificateState(),
            new BaselineCache(),
            new ReadLatencyAccumulator());

    private static Task NoRows(string step, Func<Task<StorePassSteps.StepCounts>> body) => body();

    [Fact]
    public async Task TheLauncher_StartsNoRunWhileTheHourlyTickRuns_StartsOneOnceItHasEnded_AndOnlyOneAtATime()
    {
        var worker = MakeWorker();
        var due = Start.AddHours(1);
        var behind = new FakeBuilder("heatmap", new Overlap(), new List<string>(), (_, _) => Done(behind: true));
        var builderRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hourlyGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var launches = 0;
        Func<DateTime, CancellationToken, Task> notExpected = (_, _) =>
        {
            launches++;
            return Task.CompletedTask;
        };

        Assert.False(worker.TryStartQueryStatsCatchUp(due, notExpected, CancellationToken.None), "no hourly tick has run yet");

        Assert.True(worker.TryStartStoreMaintenanceTick(
            async token =>
            {
                await worker.QueryStatsCatchUpForTests.RunHourlyTickAsync(behind.Builder, NoRows, token);
                builderRan.SetResult();
                await hourlyGate.Task;
            },
            CancellationToken.None));
        await builderRan.Task.WaitAsync(Ct);
        Assert.True(worker.QueryStatsCatchUpForTests.Wanted);
        Assert.False(worker.TryStartQueryStatsCatchUp(due, notExpected, CancellationToken.None), "the hourly tick is still running");
        Assert.Equal(0, launches);

        hourlyGate.SetResult();
        await worker.StoreMaintenanceTickForTests!.WaitAsync(Ct);

        var runGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deadlineSeen = DateTime.MinValue;
        Assert.True(worker.TryStartQueryStatsCatchUp(
            due,
            (deadline, _) =>
            {
                deadlineSeen = deadline;
                return runGate.Task;
            },
            CancellationToken.None));
        Assert.False(worker.TryStartQueryStatsCatchUp(due, notExpected, CancellationToken.None), "a run is already in flight");
        Assert.Equal(0, launches);

        /* A tick that starts at the deadline and runs its whole time cap ends before the hourly tick is due again. */
        Assert.Equal(due - DarlingWorker.QueryStatsCatchUpReserve, deadlineSeen);
        Assert.True(deadlineSeen + QueryStatsHostHourly.MaxTickDuration < due);

        runGate.SetResult();
        await worker.QueryStatsCatchUpTickForTests!.WaitAsync(Ct);
    }

    [Fact]
    public async Task TheLauncher_StartsNoRun_WhenTheHourlyTickLeftNothingBehind()
    {
        var worker = MakeWorker();
        var caughtUp = new FakeBuilder("heatmap", new Overlap(), new List<string>(), (_, _) => Done(behind: false));

        Assert.True(worker.TryStartStoreMaintenanceTick(token => worker.QueryStatsCatchUpForTests.RunHourlyTickAsync(caughtUp.Builder, NoRows, token), CancellationToken.None));
        await worker.StoreMaintenanceTickForTests!.WaitAsync(Ct);

        Assert.False(worker.TryStartQueryStatsCatchUp(Start.AddHours(1), (_, _) => Task.CompletedTask, CancellationToken.None));
        Assert.Null(worker.QueryStatsCatchUpTickForTests);
    }
}
