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
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5479: the per-server self-alerts (Collection Stopped and its siblings) run in a fleet-level pass the sweep loop
/// launches every tick, not at the top of each server's collection body. A body the memory launch guard held off, or one
/// that never finishes, used to silence them: a fleet that stopped collecting paged nobody for 25 hours.
/// </summary>
public sealed class SelfAlertFleetPassTests
{
    /* Only ever the limit on something that never happens: no assertion reads how long a step took. */
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    /* A gate that waits for the fleet pass to reach its width: generous, because it only ever fails a pass that never gets there. */
    private static readonly TimeSpan GatePatience = TimeSpan.FromSeconds(30);

    private sealed class WorkerLogger(CapturingTestLogger inner) : ILogger<DarlingWorker>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => inner.Log(logLevel, eventId, state, exception, formatter);
    }

    internal static DarlingWorker MakeWorker(CapturingTestLogger? logger = null) =>
        new(
            logger is null ? NullLogger<DarlingWorker>.Instance : new WorkerLogger(logger),
            NullLoggerFactory.Instance,
            new McpRuntimeState(),
            new WebRuntimeState(),
            new MonitoredServerRegistryState(),
            new CollectorRuntimeState(),
            new WebTlsCertificateState(),
            new BaselineCache(),
            new ReadLatencyAccumulator());

    internal static DarlingWorker.ServerLoopState MakeServer(string name, bool connected = false)
    {
        var config = new MonitoredServer { Name = name, Host = name + ".invalid" };
        return new DarlingWorker.ServerLoopState
        {
            Config = config,
            Runtime = connected
                ? new ServerRuntime
                {
                    Config = config,
                    ConnectionString = "Server=tcp:" + name + ",1433;Initial Catalog=master;Encrypt=True",
                    Target = new CollectorTargetInfo(),
                    StorageName = name,
                    ServerId = 7,
                }
                : null,
        };
    }

    /// <summary>
    /// Waits for the worker's current self-alert pass to finish, failing the test with a message if it does not within
    /// <see cref="Patience"/>. A test that counts evaluations must wait on this, not on the counter, before it starts the
    /// next pass: the counter moves inside the pass, before the pass task completes.
    /// </summary>
    internal static async Task WaitForPassToEndAsync(DarlingWorker worker, int round)
    {
        var pass = worker.SelfAlertPassForTests;
        Assert.NotNull(pass);
        try
        {
            await pass.WaitAsync(Patience, TestContext.Current.CancellationToken);

            /* #5642: the engine pass is its own task, started in the same call after the self-alert step. */
            if (worker.AlertEnginePassForTests is { } enginePass)
            {
                await enginePass.WaitAsync(Patience, TestContext.Current.CancellationToken);
            }
        }
        catch (TimeoutException)
        {
            Assert.Fail($"the self-alert pass of round {round} did not end within {Patience}");
        }
    }

    internal static async Task<bool> BecomesTrueAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Patience;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return true;
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        return condition();
    }

    /// <summary>
    /// Collection Stopped during a hold: no body is launched and none is ever called, yet the server is evaluated. On the
    /// old shape the evaluation was the first thing the body did, so a held body meant no evaluation at all.
    /// </summary>
    [Fact]
    public async Task AServerWithNoBodyLaunched_IsStillEvaluatedByTheFleetPass()
    {
        var worker = MakeWorker();
        var evaluated = new List<string>();
        worker.SelfAlertServerOverride = (server, _) =>
        {
            lock (evaluated)
            {
                evaluated.Add(server.Config.DisplayName);
            }

            return Task.CompletedTask;
        };
        var servers = new[] { MakeServer("example-sql-01"), MakeServer("example-sql-02") };

        Assert.True(worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken));

        Assert.True(await BecomesTrueAsync(() => { lock (evaluated) { return evaluated.Count == 2; } }));
        Assert.All(servers, s => Assert.Null(s.InFlightSweep));
    }

    /// <summary>
    /// The two halves of #5479 together: the memory launch guard is forced to hold (through its test seam, a sampler that
    /// reads over the line and a collection that frees nothing), a server has had no success for longer than the
    /// Collection Stopped window, and Collection Stopped fires from the fleet pass while the guard still holds and no body
    /// has been launched or called. On the old shape the alert was the first statement of the body the guard held off.
    /// The store read is the one piece stood in for: the evaluator's own judgement and edge apply run on a last success
    /// three hours back, as the evaluator's restart pins do.
    /// </summary>
    [Fact]
    public async Task CollectionStopped_FiresFromTheFleetPass_WhileTheLaunchGuardStillHolds_AndNoBodyRuns()
    {
        var harness = new DarlingSelfAlertTests.Harness();
        var start = harness.Now;
        var evaluator = harness.Build();
        var lastSuccess = start.AddHours(-3);

        var worker = MakeWorker();
        var clock = TimeSpan.Zero;
        worker.LaunchGuard = new LaunchMemoryGuard(
            () => new LaunchMemoryReading(1500L * 1024 * 1024, 1536L * 1024 * 1024, "test metric", "test limit"),
            () => { },
            () => clock,
            NullLogger.Instance);
        const int serverId = 424242;
        worker.SelfAlertServerOverride = async (server, ct) =>
        {
            var stopped = evaluator.JudgeCollectionStopped(serverId, lastSuccess, 10, 9, out var reason);
            await evaluator.ApplyCollectionStoppedAsync(serverId, server.Config.DisplayName, stopped, reason, ct);
        };
        var servers = new[] { MakeServer("example-sql-01", connected: true) };

        /* The window has not passed after the start: silent. Then it has, and the guard has held the whole time. */
        Assert.False(worker.LaunchGuard.MayLaunch(0));
        Assert.True(worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken));
        Assert.True(await BecomesTrueAsync(() => worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken)));
        Assert.Empty(harness.Deliverer.Outcomes);

        harness.Now = start.AddMinutes(30);
        servers[0].NextSelfAlertSweep = DateTime.MinValue;
        clock = TimeSpan.FromMinutes(30);
        Assert.False(worker.LaunchGuard.MayLaunch(0));
        Assert.True(await BecomesTrueAsync(() => worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken)));

        Assert.True(await BecomesTrueAsync(() => harness.Deliverer.Outcomes.Any(o => o.MetricName == "Collection Stopped")));
        var fired = Assert.Single(harness.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");
        Assert.StartsWith("No successful collection in 3 hours", fired.CurrentValue, StringComparison.Ordinal);
        Assert.True(worker.LaunchGuard.IsHolding, "the guard must still be holding when the alert fires");
        Assert.Null(servers[0].InFlightSweep);
    }

    /// <summary>
    /// #6034: the harness deliverer's outcome list is written by the pass thread while a test polls it from its own
    /// (<c>Outcomes.Any(...)</c> inside <c>BecomesTrueAsync</c>). A bare <c>List&lt;T&gt;</c> bumps its size before it stores
    /// the element, so a concurrent reader saw a null <c>AlertOutcome</c> and the poll lambda threw. Every outcome is a
    /// non-null record, so a reader must never see anything else however the writer is interleaved.
    /// </summary>
    [Fact]
    public async Task TheRecordingDelivererOutcomeList_NeverShowsAReaderANullOutcome_WhileAnotherThreadAdds()
    {
        var outcome = new AlertOutcome(
            "key", "example-sql-01", "Collection Stopped", "v", "t", null, null, null, null, false, null);

        /* The window is the instant a first outcome is being added to a list a reader is already scanning, so the writer
           hands the reader a fresh deliverer over and over and adds two outcomes to each, as the pass does. */
        DarlingSelfAlertTests.RecordingDeliverer? current = new();
        var stop = false;
        var rounds = 0;
        var writer = Task.Run(() =>
        {
            var until = DateTime.UtcNow.AddSeconds(2);
            while (DateTime.UtcNow < until && !Volatile.Read(ref stop))
            {
                var next = new DarlingSelfAlertTests.RecordingDeliverer();
                Volatile.Write(ref current, next);
                next.Outcomes.Add(outcome);
                next.Outcomes.Add(outcome);
                rounds++;
            }

            Volatile.Write(ref stop, true);
        }, TestContext.Current.CancellationToken);

        try
        {
            while (!Volatile.Read(ref stop))
            {
                var seen = Volatile.Read(ref current);
                Assert.DoesNotContain(seen!.Outcomes, o => o.MetricName == "no such metric");
            }
        }
        finally
        {
            Volatile.Write(ref stop, true);
            await writer;
        }

        Assert.True(rounds > 0);
    }

    /// <summary>
    /// A server whose body never finishes is evaluated on its cadence all the same: the pass does not look at the body.
    /// </summary>
    [Fact]
    public async Task AServerWhoseBodyNeverFinishes_StillGetsItsEvaluationOnCadence()
    {
        var worker = MakeWorker();
        var evaluations = 0;
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            Interlocked.Increment(ref evaluations);

            /* A slow tail: the counter is visible well before the pass ends, so a test that starts the next pass on the
               counter alone gets a pass still running every time (the CI race). */
            await Task.Delay(200);
        };
        var server = MakeServer("example-sql-01", connected: true);
        server.InFlightSweep = new TaskCompletionSource().Task;

        for (var round = 1; round <= 3; round++)
        {
            server.NextSelfAlertSweep = DateTime.MinValue;
            var previous = worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
            Assert.True(previous);
            Assert.True(await BecomesTrueAsync(() => Volatile.Read(ref evaluations) == round), $"round {round} was not evaluated");

            /* The counter moves inside the pass, before the pass task ends: wait for the pass itself, or the next
               TryStartSelfAlertPass sees a pass still running and returns false (the CI race). */
            await WaitForPassToEndAsync(worker, round);
        }

        /* On its cadence: a tick inside the 30 second window evaluates nothing. */
        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await WaitForPassToEndAsync(worker, 4);
        Assert.Equal(3, Volatile.Read(ref evaluations));
    }

    /// <summary>
    /// Two passes at once never evaluate the same server: while one pass is still running the next tick is skipped, and
    /// the server is evaluated once even though its stamp is due again.
    /// </summary>
    [Fact]
    public async Task APassStillRunning_MakesTheNextTickSkip_SoNoServerIsEvaluatedByTwoThreads()
    {
        var worker = MakeWorker();
        var release = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        var concurrent = 0;
        var maxConcurrent = 0;
        var evaluations = 0;
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            var now = Interlocked.Increment(ref concurrent);
            InterlockedMax(ref maxConcurrent, now);
            Interlocked.Increment(ref evaluations);
            started.TrySetResult();
            await release.Task;
            Interlocked.Decrement(ref concurrent);
        };
        var server = MakeServer("example-sql-01");

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        /* The stamp is due again, and the pass is still inside the first evaluation. */
        server.NextSelfAlertSweep = DateTime.MinValue;
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        Assert.Equal(1, Volatile.Read(ref evaluations));
        Assert.Equal(1, Volatile.Read(ref maxConcurrent));

        release.SetResult();
        Assert.True(await BecomesTrueAsync(() => worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken)));
        Assert.True(await BecomesTrueAsync(() => Volatile.Read(ref evaluations) == 2));
        Assert.Equal(1, Volatile.Read(ref maxConcurrent));
    }

    /// <summary>
    /// Runs 20 servers through the fleet pass at <paramref name="sweepWidth"/>, where every evaluation counts itself in
    /// flight, records the peak, and waits at a gate that opens once <paramref name="expectedPeak"/> evaluations are in
    /// flight together. The test asserts concurrency, never elapsed time: a loaded runner stretches every evaluation
    /// and cannot change the peak. A pass that never reaches the width fails the test with a message after
    /// <see cref="GatePatience"/>, and a pass that exceeds it shows in the peak.
    /// </summary>
    private static async Task<(int Peak, Dictionary<string, int> PerServer, string? GateFailure)> RunTwentyServersAsync(
        int sweepWidth, int expectedPeak, int? poolMaxSize = null)
    {
        var worker = MakeWorker();
        if (poolMaxSize is { } pool)
        {
            worker.ApplyDailyRunCap(pool, sweepWidth);
        }

        var concurrent = 0;
        var maxConcurrent = 0;
        var perServer = new Dictionary<string, int>();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string? gateFailure = null;
        worker.SelfAlertServerOverride = async (server, ct) =>
        {
            var inFlight = Interlocked.Increment(ref concurrent);
            InterlockedMax(ref maxConcurrent, inFlight);
            lock (perServer)
            {
                perServer[server.Config.DisplayName] = perServer.GetValueOrDefault(server.Config.DisplayName) + 1;
            }

            if (inFlight >= expectedPeak)
            {
                gate.TrySetResult();
            }

            try
            {
                await gate.Task.WaitAsync(GatePatience, ct);
            }
            catch (TimeoutException)
            {
                gateFailure = $"only {Volatile.Read(ref maxConcurrent)} evaluations were in flight together; the width is {expectedPeak}";
                gate.TrySetResult();
            }

            Interlocked.Decrement(ref concurrent);
        };
        var servers = Enumerable.Range(1, 20).Select(i => MakeServer($"example-sql-{i:00}")).ToArray();

        Assert.True(worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken, sweepWidth: sweepWidth));
        await WaitForPassToEndAsync(worker, 1);

        lock (perServer)
        {
            return (Volatile.Read(ref maxConcurrent), new Dictionary<string, int>(perServer), gateFailure);
        }
    }

    /// <summary>
    /// The fleet pass runs the servers at the fleet gate's width, not one at a time (#5481 round 1): twenty servers at
    /// width 4 are evaluated four at a time, each exactly once. The test counts what is in flight together, not how long
    /// the pass takes. At 500 servers the one-at-a-time pass overran every tick.
    /// </summary>
    [Fact]
    public async Task TheFleetPass_EvaluatesAtTheSweepWidth_NotOneServerAtATime()
    {
        var (peak, perServer, gateFailure) = await RunTwentyServersAsync(sweepWidth: 4, expectedPeak: DarlingWorker.SelfAlertStepWidthFor(null, 4));

        Assert.Null(gateFailure);
        Assert.Equal(20, perServer.Count);
        Assert.All(perServer.Values, n => Assert.Equal(1, n));
        Assert.Equal(DarlingWorker.SelfAlertStepWidthFor(null, 4), peak);
    }

    /// <summary>
    /// M1 (#5481 round 2), #10164: the alert passes' width budget. With no pool bound it is the sweep width capped at half
    /// of <see cref="DarlingWorker.DailyRunPoolReserve"/>, as before. With a pool it is the headroom the sweep bodies and
    /// the daily-run cap leave beyond half the reserve, never below 4 (or the sweep width, when that is smaller), never
    /// above 16, and never above the sweep width. Either way the passes' reads never take the web viewer's and the MCP
    /// tools' half of the reserve (see the pool-bound invariant in <c>DailyRunCapAndWatchdogTests</c>).
    /// </summary>
    [Theory]
    [InlineData(null, 1, 1)]
    [InlineData(null, 2, 2)]
    [InlineData(null, 4, 4)]
    [InlineData(null, 9, 4)]
    [InlineData(null, 16, 4)]
    [InlineData(null, 0, 1)]
    [InlineData(null, int.MaxValue, 4)]
    [InlineData(24, 9, 4)]
    [InlineData(24, 16, 4)]
    [InlineData(100, 16, 16)]
    [InlineData(100, 9, 9)]
    [InlineData(100, 1, 1)]
    [InlineData(60, 16, 16)]
    [InlineData(40, 9, 9)]
    [InlineData(40, 16, 4)]
    [InlineData(6, 9, 4)]
    [InlineData(2, 1, 1)]
    public void TheAlertPassBudget_IsThePoolHeadroomBeyondHalfTheReserve(int? pool, int sweepWidth, int expected)
    {
        var budget = DarlingWorker.SelfAlertPassWidthFor(pool, sweepWidth);
        Assert.Equal(expected, budget);
        Assert.True(budget <= DarlingWorker.MaxAlertPassBudget);
    }

    /// <summary>
    /// #10164: a fleet with a roomy store pool evaluates more than 2 servers at once. A pool of 100 at sweep width 16 gives
    /// a budget of 16, so the self-alert step runs 8 at a time. RED before, when the step ran 2 at a time whatever the pool.
    /// </summary>
    [Fact]
    public async Task TheFleetPass_OnARoomyPool_EvaluatesAtItsShareOfTheBudget()
    {
        var wide = DarlingWorker.SelfAlertStepWidthFor(100, 16);
        Assert.Equal(8, wide);

        var (peak, perServer, gateFailure) = await RunTwentyServersAsync(sweepWidth: 16, expectedPeak: wide, poolMaxSize: 100);

        Assert.Null(gateFailure);
        Assert.Equal(20, perServer.Count);
        Assert.Equal(wide, peak);
    }

    /// <summary>
    /// #10164: overruns in one hour give one Warning, which carries how many passes overran since the previous line and the
    /// longest overrun. The first pass warns at once. Two later passes that also overrun log nothing at Warning. An hour
    /// after the first line, the next overrun warns with the passes counted since then. The first pass still ran when its line was written, so it counts once more in the next window (its second tick), which makes four, not three.
    /// </summary>
    [Fact]
    public async Task OverrunsWithinAnHour_GiveOneWarning_WithTheCountAndTheLongest()
    {
        var logger = new CapturingTestLogger();
        var worker = MakeWorker(logger);
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
        };
        var server = MakeServer("example-sql-01");

        async Task OverrunningPassAsync(int seconds)
        {
            started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            server.NextSelfAlertSweep = DateTime.MinValue;
            Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
            await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);
            now += TimeSpan.FromSeconds(seconds);
            Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
            now += TimeSpan.FromSeconds(1);
            Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
            release.SetResult();
            await worker.SelfAlertPassForTests!.WaitAsync(Patience, TestContext.Current.CancellationToken);
        }

        await OverrunningPassAsync(70);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains("1 pass(es) overran since the last line", logger.Joined);

        await OverrunningPassAsync(100);
        await OverrunningPassAsync(40);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));

        now += TimeSpan.FromHours(1);
        await OverrunningPassAsync(50);
        Assert.Equal(2, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains("4 pass(es) overran since the last line of this kind, the longest for 101s", logger.Joined);
    }

    /// <summary>
    /// M1: a fleet at <c>max_concurrent_sweeps = 16</c> evaluates at most 4 servers at once. RED on the round-1 shape,
    /// where the pass took the full sweep width and ran 16 store reads beside 16 sweep bodies on a pool of 24.
    /// </summary>
    [Fact]
    public async Task TheFleetPass_AtSweepWidthSixteen_NeverEvaluatesMoreThanTheCappedWidthAtOnce()
    {
        var capped = DarlingWorker.SelfAlertStepWidthFor(null, 16);
        Assert.Equal(DarlingWorker.DailyRunPoolReserve / 4, capped);

        var (peak, perServer, gateFailure) = await RunTwentyServersAsync(sweepWidth: 16, expectedPeak: capped);

        Assert.Null(gateFailure);
        Assert.Equal(20, perServer.Count);
        Assert.All(perServer.Values, n => Assert.Equal(1, n));
        Assert.Equal(capped, peak);
    }

    /// <summary>
    /// L1 (#5481 round 2): a pass that has run 20 seconds is past one 15-second tick but inside the 30-second server
    /// cadence, so the tick that skips logs nothing. RED on round 1, which warned on every skip.
    /// </summary>
    [Fact]
    public async Task APassPastOneTickButInsideTheCadence_LogsNoWarning()
    {
        var logger = new CapturingTestLogger();
        var worker = MakeWorker(logger);
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
        };
        var server = MakeServer("example-sql-01");

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        now += TimeSpan.FromSeconds(15);
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        now += TimeSpan.FromSeconds(5);
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));

        Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));
        release.SetResult();
        Assert.True(await BecomesTrueAsync(() => worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken)));
    }

    /// <summary>
    /// L1: a pass that has run 70 seconds has outrun the 30-second cadence, so exactly one Warning is logged for it,
    /// with how long it has run, however many ticks skip. A pass after it that also overruns warns once again.
    /// </summary>
    [Fact]
    public async Task APassThatOutrunsTheCadence_LogsExactlyOneWarning_WithHowLongItHasRun()
    {
        var logger = new CapturingTestLogger();
        var worker = MakeWorker(logger);
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
        };
        var server = MakeServer("example-sql-01");

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await started.Task.WaitAsync(Patience, TestContext.Current.CancellationToken);

        now += TimeSpan.FromSeconds(20);
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        now += TimeSpan.FromSeconds(50);
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        now += TimeSpan.FromSeconds(15);
        Assert.False(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains("running for 70s", logger.Joined);
        release.SetResult();
        Assert.True(await BecomesTrueAsync(() => worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken)));
    }

    /// <summary>
    /// A cancellation inside one server's evaluation that is not the service shutting down (the custom-alert evaluator
    /// rethrows every <see cref="OperationCanceledException"/>) is logged and the pass goes on to the servers after it
    /// (#5481 round 1). It used to end the pass, and the servers behind it starved if it repeated.
    /// </summary>
    [Fact]
    public async Task ANonShutdownCancellationInOneServer_IsLogged_AndTheRestOfThePassGoesOn()
    {
        var logger = new CapturingTestLogger();
        var worker = MakeWorker(logger);
        var evaluated = new List<string>();
        worker.SelfAlertServerOverride = (server, _) =>
        {
            lock (evaluated)
            {
                evaluated.Add(server.Config.DisplayName);
            }

            if (server.Config.DisplayName == "example-sql-01")
            {
                throw new OperationCanceledException("a timeout inside one evaluator");
            }

            return Task.CompletedTask;
        };

        Assert.True(worker.TryStartSelfAlertPass(
            [MakeServer("example-sql-01"), MakeServer("example-sql-02"), MakeServer("example-sql-03")],
            TestContext.Current.CancellationToken, sweepWidth: 1));

        Assert.True(await BecomesTrueAsync(() => { lock (evaluated) { return evaluated.Count == 3; } }));
        Assert.Equal(["example-sql-01", "example-sql-02", "example-sql-03"], evaluated);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Error));
        Assert.Contains("self-alert pass failed", logger.Joined);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        do
        {
            seen = Volatile.Read(ref target);
        }
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) != seen);
    }

    /// <summary>
    /// A retired server is skipped, and one server's throw is logged without skipping the servers after it.
    /// </summary>
    [Fact]
    public async Task ARetiredServerIsSkipped_AndOneServersThrowDoesNotSkipTheRest()
    {
        var worker = MakeWorker();
        var evaluated = new List<string>();
        worker.SelfAlertServerOverride = (server, _) =>
        {
            lock (evaluated)
            {
                evaluated.Add(server.Config.DisplayName);
            }

            if (server.Config.DisplayName == "example-sql-01")
            {
                throw new InvalidOperationException("store read failed");
            }

            return Task.CompletedTask;
        };
        var retired = MakeServer("example-sql-00");
        retired.Retired = true;

        Assert.True(worker.TryStartSelfAlertPass([retired, MakeServer("example-sql-01"), MakeServer("example-sql-02")], TestContext.Current.CancellationToken));

        Assert.True(await BecomesTrueAsync(() => { lock (evaluated) { return evaluated.Count == 2; } }));
        lock (evaluated)
        {
            Assert.Equal(["example-sql-01", "example-sql-02"], evaluated.Order().ToArray());
        }
    }

    /// <summary>
    /// An operator pause still evaluates nothing, as before: the launch sits after the pause's <c>continue</c>, before the
    /// launch loop and outside the memory guard's branch, and the body no longer evaluates anything itself.
    /// </summary>
    [Fact]
    public void TheLoopLaunchesThePass_AfterThePauseContinue_BeforeTheLaunchLoop_AndTheBodyEvaluatesNothing()
    {
        var source = ServerConnectBackoffTests.ReadWorkerSource();
        var loop = source.IndexOf("private async Task RunCollectionLoopAsync(", StringComparison.Ordinal);
        Assert.True(loop > 0);

        var pause = source.IndexOf("if (!ShouldRunCollection(_paused))", loop, StringComparison.Ordinal);
        var pauseContinue = source.IndexOf("continue;", pause, StringComparison.Ordinal);
        /* #5642: the call carries the engine, the config and the notification service, so it spans lines. */
        var launchMatch = System.Text.RegularExpressions.Regex.Match(
            source[loop..],
            @"TryStartSelfAlertPass\(\s*sweepTargets, stoppingToken, StoreConfigProvider\.ClampConcurrentSweeps\(config\.MaxConcurrentSweeps\),\s*engine, config, notificationService\);");
        Assert.True(launchMatch.Success, "the pass launch no longer carries the engine, the config and the notification service");
        var launch = loop + launchMatch.Index;
        var guard = source.IndexOf("var mayLaunchSweeps = _launchMemoryGuard.MayLaunch(", loop, StringComparison.Ordinal);
        var launchLoop = source.IndexOf("foreach (var server in sweepTargets)", loop, StringComparison.Ordinal);
        Assert.True(pause > 0 && pauseContinue > pause, "the pause gate was not found");
        Assert.True(launch > pauseContinue, "the self-alert pass must sit after the operator pause's continue");
        Assert.True(launch < guard && launch < launchLoop, "the self-alert pass must not depend on the guard or the launch loop");
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(source, @"TryStartSelfAlertPass\(\s*sweepTargets"));

        var bodyStart = source.IndexOf("private async Task ProcessServerSweepAsync(", StringComparison.Ordinal);
        var nextMember = System.Text.RegularExpressions.Regex.Match(
            source.Substring(bodyStart + 100), @"\r?\n    (?:private|internal|public|protected)[^\r\n]*\(");
        Assert.True(nextMember.Success, "the member after the body was not found");
        var body = source.Substring(bodyStart, 100 + nextMember.Index);
        Assert.Contains("RunDueCollectorsAsync(server, runner", body, StringComparison.Ordinal);
        Assert.DoesNotContain("EvaluateStoreAlertsAsync", body, StringComparison.Ordinal);
        Assert.DoesNotContain("EvaluateServerAsync", body, StringComparison.Ordinal);
        Assert.DoesNotContain("NextSelfAlertSweep", body, StringComparison.Ordinal);
        Assert.DoesNotContain("NextCustomAlertSweep", body, StringComparison.Ordinal);

        /* #5642: the alert evaluation and the pileup finding left the body for the pass. */
        Assert.DoesNotContain("EvaluateAlertsAsync", body, StringComparison.Ordinal);
        Assert.DoesNotContain("EvaluateSameStatementPileupAsync", body, StringComparison.Ordinal);
        Assert.DoesNotContain("NextAlertSweep", body, StringComparison.Ordinal);
        Assert.DoesNotContain("NextPileupSweep", body, StringComparison.Ordinal);

        var passStart = source.IndexOf("private async Task RunSelfAlertPassAsync(", StringComparison.Ordinal);
        var passEnd = source.IndexOf("Counts the collector slots that came due", passStart, StringComparison.Ordinal);
        Assert.True(passStart > 0 && passEnd > passStart, "the fleet pass was not found");
        var pass = source.Substring(passStart, passEnd - passStart);
        var selfAt = pass.IndexOf("EvaluateStoreAlertsAsync", StringComparison.Ordinal);
        var alertAt = pass.IndexOf("EvaluateAlertsAsync(engine!", StringComparison.Ordinal);
        var pileupAt = pass.IndexOf("EvaluateSameStatementPileupAsync(server", StringComparison.Ordinal);
        Assert.True(selfAt > 0 && alertAt > selfAt, "self-alerts must come first in the pass lambda, then the alert evaluation");
        Assert.True(pileupAt > alertAt, "the pileup step follows the alert step in the pass lambda");
        Assert.Contains("NextAlertSweep", pass, StringComparison.Ordinal);
        Assert.Contains("NextPileupSweep", pass, StringComparison.Ordinal);

        /* Shutdown waits for the tracked pass like it does for the ticks. */
        Assert.Contains("inFlightSweeps.Add(_selfAlertPass);", source, StringComparison.Ordinal);
    }

    /// <summary>
    /// The held-slot count sits at the guard's break, and the first pass that launches again raises the skip-credit floor
    /// the way the first pass after an operator pause does, before any body launches.
    /// </summary>
    [Fact]
    public void TheLoop_CountsHeldSlotsAtTheGuardBreak_AndResumesTheFloorBeforeTheFirstLaunch()
    {
        var source = ServerConnectBackoffTests.ReadWorkerSource();
        var loop = source.IndexOf("private async Task RunCollectionLoopAsync(", StringComparison.Ordinal);
        var held = source.IndexOf("if (!mayLaunchSweeps)", loop, StringComparison.Ordinal);
        var count = source.IndexOf("CountHeldSlots(sweepTargets, DateTime.UtcNow);", held, StringComparison.Ordinal);
        var brk = source.IndexOf("break;", count, StringComparison.Ordinal);
        var resumeIf = source.IndexOf("if (heldSinceLastLaunch)", brk, StringComparison.Ordinal);
        var resume = source.IndexOf("_skipCreditFloor.Resume(DateTime.UtcNow);", resumeIf, StringComparison.Ordinal);
        var launch = source.IndexOf("server.InFlightSweep = ProcessServerSweepAsync(", loop, StringComparison.Ordinal);

        Assert.True(held > 0 && count > held && brk > count, "the held-slot count must come before the guard's break");
        Assert.True(resumeIf > brk && resume > resumeIf && resume < launch, "the floor must be raised before any body launches");
    }

    /// <summary>
    /// Held slots: 10 minutes of a 1-minute collector's slots come due while the guard holds the pass off, and each is
    /// counted once, within a pass of its due time, spread over the passes. The first launch after the release counts none
    /// of them again, because the loop raises the floor. On the old shape the hold counted 0 and the release counted 10.
    /// </summary>
    [Fact]
    public async Task HeldSlots_AreCountedAsTheyComeDue_AndTheFirstLaunchAfterTheReleaseCountsNoneOfThemAgain()
    {
        var worker = MakeWorker();
        var server = MakeServer("example-sql-01", connected: true);
        var held = DateTime.UtcNow.AddMinutes(-10);
        server.NextDue["wait_stats"] = held;
        var stats = worker.FleetGateStatsForTest!;

        long previous = 0;
        var perPass = new List<long>();
        for (var pass = 1; pass * 15 <= 600; pass++)
        {
            worker.CountHeldSlots([server], held.AddSeconds(pass * 15));
            var skipped = stats.Snapshot().Skipped;
            perPass.Add(skipped - previous);
            previous = skipped;
        }

        /* 10 minutes, 1-minute slots: the slot at the stamp is served by the first run, and the 10 after it are lost. */
        Assert.Equal(10, previous);
        Assert.All(perPass, n => Assert.InRange(n, 0, 1));
        Assert.Equal(40, perPass.Count);
        Assert.Equal(10, perPass.Count(n => n == 1));

        /* A pass that counts again at the same time counts nothing. */
        Assert.Equal(0, worker.CountHeldSlots([server], held.AddMinutes(10)));

        /* The release: the loop raises the floor, then the first body runs the slot. It counts no skipped slot. */
        worker.SkipCreditFloorForTest.Resume(DateTime.UtcNow);
        worker.RunOneBodyOverride = (_, _, _, _) => Task.FromResult(1);
        var before = stats.Snapshot();
        await worker.RunDueCollectorsAsync(server, null!, TestContext.Current.CancellationToken);
        var after = stats.Snapshot();

        Assert.Equal(before.Skipped, after.Skipped);
        Assert.True(after.Run > before.Run, "the slot at the stamp must run after the release");
    }

    /// <summary>
    /// Without the floor raise the same release would count the held slots a second time: this is the burst the field saw.
    /// It pins that the raise is what stops it, so a loop that stopped calling it would show here.
    /// </summary>
    [Fact]
    public async Task WithoutTheFloorRaise_TheFirstLaunchAfterTheHoldWouldCountTheHeldSlotsAgain()
    {
        var worker = MakeWorker();
        var server = MakeServer("example-sql-01", connected: true);
        server.NextDue["wait_stats"] = DateTime.UtcNow.AddMinutes(-10);
        worker.RunOneBodyOverride = (_, _, _, _) => Task.FromResult(1);
        var stats = worker.FleetGateStatsForTest!;

        await worker.RunDueCollectorsAsync(server, null!, TestContext.Current.CancellationToken);

        Assert.InRange(stats.Snapshot().Skipped, 9, 10);
    }

    [Fact]
    public void AServerWithABodyInFlight_ADisconnectedServer_AndARetiredServer_AreNotCountedByTheHold()
    {
        var worker = MakeWorker();
        var due = DateTime.UtcNow.AddMinutes(-10);
        var inFlight = MakeServer("example-sql-01", connected: true);
        inFlight.InFlightSweep = new TaskCompletionSource().Task;
        var disconnected = MakeServer("example-sql-02");
        var retired = MakeServer("example-sql-03", connected: true);
        retired.Retired = true;
        foreach (var s in new[] { inFlight, disconnected, retired })
        {
            s.NextDue["wait_stats"] = due;
        }

        Assert.Equal(0, worker.CountHeldSlots([inFlight, disconnected, retired], DateTime.UtcNow));
    }
}

/// <summary>
/// The live half of the fleet pass tests (#5479, #5481 round 1): the production evaluator reads a real store, so the
/// class joins the shared-store collection instead of serializing the pure tests above with it.
/// </summary>
[Collection("live-postgres")]
public sealed class SelfAlertFleetPassLiveTests
{
    private const int LivePassServerId = -770179;

    /// <summary>
    /// The production evaluator through the fleet pass, with the memory guard forced to hold (#5481 round 1). Every other
    /// test here stands in for the evaluation; this one reads the store. A server's last SUCCESS collection_log row is
    /// three hours old, the guard holds and no body is launched, and Collection Stopped is delivered.
    /// </summary>
    [Fact]
    public async Task LiveStore_CollectionStopped_FiresFromTheProductionEvaluator_ThroughTheFleetPass_WhileTheGuardHolds()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live fleet pass.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteLivePassRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var utcNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            using (var insert = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, 'example-sql-live', 'wait_stats', $3, 0, 'SUCCESS', NULL, 0, 0, 0)", connection))
            {
                insert.Parameters.AddWithValue(9_100_000L);
                insert.Parameters.AddWithValue(LivePassServerId);
                insert.Parameters.AddWithValue(utcNow.AddHours(-3));
                await insert.ExecuteNonQueryAsync(ct);
            }

            var harness = new DarlingSelfAlertTests.Harness { Now = DateTime.UtcNow };

            /* The alert reaches the store through the production deliverer and history writer, so the test can read it
               back from the alert history as well as from what the recording deliverer received (#5481 round 2). */
            var alertSettings = new DarlingAlertSettings(new DarlingConfig());
            var historyWriter = new PgAlertHistoryStore(postgres, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds);
            harness.Deliverer.Inner = new DarlingAlertDeliverer(
                alertSettings,
                historyWriter,
                new WebhookAlertService(alertSettings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, historyWriter),
                NullLogger.Instance);
            var worker = SelfAlertFleetPassTests.MakeWorker();
            worker.StoreForTests = postgres;
            worker.SelfAlertsForTests = harness.Build();
            var clock = TimeSpan.Zero;
            worker.LaunchGuard = new LaunchMemoryGuard(
                () => new LaunchMemoryReading(1500L * 1024 * 1024, 1536L * 1024 * 1024, "test metric", "test limit"),
                () => { },
                () => clock,
                NullLogger.Instance);
            var server = SelfAlertFleetPassTests.MakeServer("example-sql-live");
            server.Config.StoredServerId = LivePassServerId;

            /* The service has just started: the stale row is judged from the start, so the first pass is silent. */
            Assert.False(worker.LaunchGuard.MayLaunch(0));
            Assert.True(worker.TryStartSelfAlertPass([server], ct));
            Assert.True(await SelfAlertFleetPassTests.BecomesTrueAsync(() => worker.TryStartSelfAlertPass([server], ct)));
            Assert.DoesNotContain(harness.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            /* Past the window since the start, with the guard still holding and no body launched or called. */
            harness.Now = harness.Now.AddMinutes(31);
            clock = TimeSpan.FromMinutes(31);
            server.NextSelfAlertSweep = DateTime.MinValue;
            Assert.False(worker.LaunchGuard.MayLaunch(0));
            Assert.True(await SelfAlertFleetPassTests.BecomesTrueAsync(() => worker.TryStartSelfAlertPass([server], ct)));

            Assert.True(await SelfAlertFleetPassTests.BecomesTrueAsync(() => harness.Deliverer.Outcomes.Any(o => o.MetricName == "Collection Stopped")));
            Assert.Single(harness.Deliverer.Outcomes, o => o.MetricName == "Collection Stopped");

            /* And the history: the production writer put exactly one Collection Stopped row in config_alert_log. The first
               pass's silence is asserted above through the deliverer. */
            Assert.True(await SelfAlertFleetPassTests.BecomesTrueAsync(() => CountHistoryRowsAsync(connection, ct).GetAwaiter().GetResult() >= 1));
            Assert.Equal(1, await CountHistoryRowsAsync(connection, ct));
            Assert.True(worker.LaunchGuard.IsHolding, "the guard must still be holding when the alert fires");
            Assert.Null(server.InFlightSweep);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteLivePassRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    private static async Task<long> CountHistoryRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var read = new NpgsqlCommand(
            "SELECT count(*) FROM config_alert_log WHERE server_name = 'example-sql-live' AND metric_name = 'Collection Stopped';", connection);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    private static async Task DeleteLivePassRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collection_log WHERE server_id = {LivePassServerId}; "
            + "DELETE FROM config_alert_log WHERE server_name = 'example-sql-live' AND metric_name = 'Collection Stopped';", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}

/// <summary>
/// #5479: the pure rule behind the held-slot count.
/// </summary>
public sealed class HeldSlotsTests
{
    private static readonly DateTime T0 = new(2026, 10, 7, 12, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);

    [Fact]
    public void AGridCollector_LosesASlotOnceTheNextOneIsDue_TheNumberALateRunWouldStepOver()
    {
        Assert.Equal(0, HeldSlots.Lost(T0, T0, DateTime.MinValue, Minute, Minute));
        Assert.Equal(0, HeldSlots.Lost(T0, T0.AddSeconds(59), DateTime.MinValue, Minute, Minute));
        Assert.Equal(1, HeldSlots.Lost(T0, T0.AddSeconds(60), DateTime.MinValue, Minute, Minute));

        for (var seconds = 0; seconds <= 6 * 3600; seconds += 15)
        {
            var now = T0.AddSeconds(seconds);
            Assert.Equal(CollectorCadence.SkippedSlots(T0, now, Minute), HeldSlots.Lost(T0, now, DateTime.MinValue, Minute, Minute));
        }
    }

    [Fact]
    public void ASlotIsCountedOnce_WhateverTheNumberOfPasses_AndSpreadOverThePassesAsTheyComeDue()
    {
        var mark = default(HeldSlotMark);
        long counted = 0;
        var perPass = new List<long>();
        for (var pass = 1; pass <= 4 * 60; pass++)
        {
            var n = HeldSlots.Newly(T0, T0.AddSeconds(pass * 15), DateTime.MinValue, Minute, Minute, ref mark);
            counted += n;
            perPass.Add(n);
        }

        Assert.Equal(60, counted);
        Assert.All(perPass, n => Assert.InRange(n, 0, 1));

        /* The same instant again, and an earlier one, add nothing. */
        Assert.Equal(0, HeldSlots.Newly(T0, T0.AddHours(1), DateTime.MinValue, Minute, Minute, ref mark));
        Assert.Equal(0, HeldSlots.Newly(T0, T0.AddMinutes(30), DateTime.MinValue, Minute, Minute, ref mark));
    }

    [Fact]
    public void AMovedStamp_StartsTheCountAgain_BecauseABodyRanAndCountedItsOwnSlots()
    {
        var mark = default(HeldSlotMark);
        Assert.Equal(5, HeldSlots.Newly(T0, T0.AddMinutes(5), DateTime.MinValue, Minute, Minute, ref mark));

        var moved = T0.AddMinutes(6);
        Assert.Equal(0, HeldSlots.Newly(moved, T0.AddMinutes(6), DateTime.MinValue, Minute, Minute, ref mark));
        Assert.Equal(2, HeldSlots.Newly(moved, T0.AddMinutes(8), DateTime.MinValue, Minute, Minute, ref mark));
    }

    /// <summary>The interval changes mid-hold (a reload from 60 to 1 minute during a 2 hour hold): the due stamp stays, so
    /// counting at the new interval from the stamp would invent 119 slots at once. The mark restarts at the change and only
    /// slots after it count (#5481 round 1).</summary>
    [Fact]
    public void AnIntervalChangeMidHold_RestartsTheMark_AndInventsNoSlots()
    {
        var hour = TimeSpan.FromMinutes(60);
        var mark = default(HeldSlotMark);
        Assert.Equal(2, HeldSlots.Newly(T0, T0.AddHours(2), DateTime.MinValue, hour, hour, ref mark));

        var change = T0.AddHours(2);
        Assert.Equal(0, HeldSlots.Newly(T0, change, DateTime.MinValue, Minute, Minute, ref mark));
        Assert.Equal(0, HeldSlots.Newly(T0, change.AddSeconds(59), DateTime.MinValue, Minute, Minute, ref mark));

        /* From the change on: the slot at the change is lost a minute later, then one a minute. */
        Assert.Equal(1, HeldSlots.Newly(T0, change.AddMinutes(1), DateTime.MinValue, Minute, Minute, ref mark));
        Assert.Equal(4, HeldSlots.Newly(T0, change.AddMinutes(5), DateTime.MinValue, Minute, Minute, ref mark));
    }

    [Fact]
    public void ARaisedFloor_CountsFromTheFloor_AndNeverCountsASlotBeforeIt()
    {
        var mark = default(HeldSlotMark);
        Assert.Equal(10, HeldSlots.Newly(T0, T0.AddMinutes(10), DateTime.MinValue, Minute, Minute, ref mark));

        /* The loop was not running for a while (a sleep): the floor moves to now, and only slots after it count. */
        var floor = T0.AddMinutes(10);
        Assert.Equal(0, HeldSlots.Newly(T0, T0.AddMinutes(10), floor, Minute, Minute, ref mark));
        Assert.Equal(3, HeldSlots.Newly(T0, T0.AddMinutes(13), floor, Minute, Minute, ref mark));

        /* The release raises the floor to now: nothing before it counts, so the first body counts none of the hold. */
        var release = T0.AddMinutes(13).AddSeconds(30);
        Assert.Equal(0, HeldSlots.Lost(T0, release, release, Minute, Minute));
    }

    [Fact]
    public void ACollectorWithARunTime_LosesItsDayOnceTheGraceHasPassed_NotWhenTheNextDayIsDue()
    {
        var day = TimeSpan.FromDays(1);
        var grace = CollectorRunTime.Grace;

        Assert.Equal(0, HeldSlots.Lost(T0, T0.Add(grace).AddSeconds(-1), DateTime.MinValue, day, grace));
        Assert.Equal(1, HeldSlots.Lost(T0, T0.Add(grace), DateTime.MinValue, day, grace));
        Assert.Equal(1, HeldSlots.Lost(T0, T0.AddDays(1), DateTime.MinValue, day, grace));
        Assert.Equal(2, HeldSlots.Lost(T0, T0.AddDays(1).Add(grace), DateTime.MinValue, day, grace));
    }
}
