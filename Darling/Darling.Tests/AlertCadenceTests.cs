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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5642: the Darling alert evaluation and the same-statement-pileup finding run in the #5479 fleet pass, on the pass's
/// 30 s stamps, after the self-alerts, not after the collection sweep inside each server's body. A body that ran for
/// minutes (or never finished) used to hold every alert on its server back: the field case was a server whose sweep took
/// minutes, so its High CPU alert came a sweep late. These tests drive the real pass with seams in place of the store
/// reads and the engine; no test waits on a real interval (the stamps are reset by hand, as the #5479 tests do).
/// </summary>
public sealed class AlertCadenceTests
{
    private static string BodyOf(string source)
    {
        var bodyStart = source.IndexOf("private async Task ProcessServerSweepAsync(", StringComparison.Ordinal);
        Assert.True(bodyStart > 0, "the body was not found");
        var nextMember = Regex.Match(source.Substring(bodyStart + 100), @"\r?\n    (?:private|internal|public|protected)[^\r\n]*\(");
        Assert.True(nextMember.Success, "the member after the body was not found");
        return source.Substring(bodyStart, 100 + nextMember.Index);
    }

    private static string PassOf(string source)
    {
        var passStart = source.IndexOf("private async Task RunSelfAlertPassAsync(", StringComparison.Ordinal);
        var passEnd = source.IndexOf("Counts the collector slots that came due", passStart, StringComparison.Ordinal);
        Assert.True(passStart > 0 && passEnd > passStart, "the fleet pass was not found");
        return source.Substring(passStart, passEnd - passStart);
    }

    /// <summary>
    /// The field case: the server's body is still running (a slow sweep that has not ended) and its alert evaluation runs
    /// on the pass's cadence all the same, three times in three passes, while the body's task is still incomplete. On the
    /// old shape the evaluation was the last step of the body, so the counter stayed at zero for as long as the body ran.
    /// </summary>
    [Fact]
    public async Task AnAlertIsEvaluated_OnCadence_WhileASlowSweepIsStillRunning()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var evaluations = 0;
        worker.AlertServerOverride = async (_, _) =>
        {
            Interlocked.Increment(ref evaluations);
            await Task.Delay(50);
        };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);
        var slowSweep = new TaskCompletionSource();
        server.InFlightSweep = slowSweep.Task;

        for (var round = 1; round <= 3; round++)
        {
            server.NextAlertSweep = DateTime.MinValue;
            Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
            await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, round);
            Assert.Equal(round, Volatile.Read(ref evaluations));
        }

        Assert.False(slowSweep.Task.IsCompleted, "the sweep must still be running for this to be the field case");

        /* Inside the 30 s window a tick evaluates nothing: the cadence is the stamp's, not the tick's. */
        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 4);
        Assert.Equal(3, Volatile.Read(ref evaluations));
        slowSweep.SetResult();
    }

    /// <summary>
    /// At most one pass runs at a time, so a server's alert evaluation is never run by two threads: while the first
    /// evaluation is still going, the next ticks launch no second pass even though the stamp is due again.
    /// </summary>
    [Fact]
    public async Task AtMostOnePassRunsAtATime_SoAServersAlertEvaluationNeverOverlapsItself()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var release = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        var concurrent = 0;
        var maxConcurrent = 0;
        var evaluations = 0;
        worker.AlertServerOverride = async (_, _) =>
        {
            var now = Interlocked.Increment(ref concurrent);
            int seen;
            while (now > (seen = Volatile.Read(ref maxConcurrent)) && Interlocked.CompareExchange(ref maxConcurrent, now, seen) != seen)
            {
            }

            Interlocked.Increment(ref evaluations);
            started.TrySetResult();
            await release.Task;
            Interlocked.Decrement(ref concurrent);
        };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await started.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        server.NextAlertSweep = DateTime.MinValue;
        /* The self-alert slot is free (#5642), so those ticks start self-alert passes; the engine pass is still running, so
           none of them starts a second one. */
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        Assert.False(worker.TryStartAlertEnginePass([server], 4, null, null, null, TestContext.Current.CancellationToken));
        Assert.Equal(1, Volatile.Read(ref evaluations));
        Assert.Equal(1, Volatile.Read(ref maxConcurrent));

        release.SetResult();
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);
        server.NextAlertSweep = DateTime.MinValue;
        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 2);
        Assert.Equal(2, Volatile.Read(ref evaluations));
        Assert.Equal(1, Volatile.Read(ref maxConcurrent));
    }

    /// <summary>
    /// Within one server's step the order is self-alerts, then the alert evaluation, then the pileup finding: a slow
    /// alert read (a server under pressure) must never delay Collection Stopped. A server's alert step is also
    /// independent of the other servers' steps, so a stuck server leaves the rest evaluated.
    /// </summary>
    [Fact]
    public async Task SelfAlertsRunFirst_ThenTheAlertEvaluation_ThenThePileup()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var order = new List<string>();
        void Record(string step, string server)
        {
            lock (order)
            {
                order.Add(server + ":" + step);
            }
        }

        worker.SelfAlertServerOverride = (s, _) => { Record("self", s.Config.DisplayName); return Task.CompletedTask; };
        worker.AlertServerOverride = (s, _) => { Record("alert", s.Config.DisplayName); return Task.CompletedTask; };
        worker.PileupServerOverride = (s, _) => { Record("pileup", s.Config.DisplayName); return Task.CompletedTask; };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);

        Assert.Equal(["example-sql-01:self", "example-sql-01:alert", "example-sql-01:pileup"], order);
    }

    /// <summary>
    /// A self-alert that throws is logged and ends only that server's self-alert step: the other server is still
    /// evaluated, and since the engine reads run in their own pass (#5642) the failing server's alert evaluation runs too.
    /// </summary>
    [Fact]
    public async Task OneServersThrowingSelfAlert_DoesNotKeepTheOtherServersAlertsFromRunning()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var alerted = new List<string>();
        worker.SelfAlertServerOverride = (s, _) =>
            s.Config.DisplayName == "example-sql-01" ? throw new InvalidOperationException("a self-alert read failed") : Task.CompletedTask;
        worker.AlertServerOverride = (s, _) =>
        {
            lock (alerted)
            {
                alerted.Add(s.Config.DisplayName);
            }

            return Task.CompletedTask;
        };
        var servers = new[]
        {
            SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true),
            SelfAlertFleetPassTests.MakeServer("example-sql-02", connected: true),
        };

        Assert.True(worker.TryStartSelfAlertPass(servers, TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);

        /* The engine pass is its own pass since #5642: a throw in the first server's self-alert step does not skip its
           alert evaluation either, so a failing self-alert read never silences the engine alerts on the same server. */
        Assert.Equal(["example-sql-01", "example-sql-02"], alerted.Order().ToArray());
    }

    /// <summary>
    /// A server whose runtime dropped is still evaluated, from the store, with its last known target (ruling 5): the
    /// server under enough pressure to drop is the one that needs the alert. A server that never connected has no target
    /// and is skipped. The seam sits behind the same runtime test the production call does.
    /// </summary>
    [Fact]
    public async Task AServerWhoseRuntimeDropped_IsStillEvaluated_AndOneThatNeverConnectedIsNot()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var alerted = new List<string>();
        worker.AlertServerOverride = (s, _) =>
        {
            lock (alerted)
            {
                alerted.Add(s.Config.DisplayName);
            }

            return Task.CompletedTask;
        };
        var dropped = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);
        dropped.LastKnownRuntime = dropped.Runtime;
        dropped.Runtime = null;
        var neverConnected = SelfAlertFleetPassTests.MakeServer("example-sql-02");

        Assert.Null(dropped.Runtime);
        Assert.NotNull(dropped.AlertRuntime);
        Assert.Null(neverConnected.AlertRuntime);

        Assert.True(worker.TryStartSelfAlertPass([dropped, neverConnected], TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);

        Assert.Equal(["example-sql-01"], alerted);
    }

    /// <summary>
    /// The pileup finding rides the pass for a SQL Server target with a live runtime only: it reads the pileup shape out
    /// of sys.dm_exec_requests snapshots, which a dropped or never-connected server has no fresh copy of.
    /// </summary>
    [Fact]
    public async Task ThePileupStep_NeedsALiveRuntime()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var pileup = new List<string>();
        worker.PileupServerOverride = (s, _) =>
        {
            lock (pileup)
            {
                pileup.Add(s.Config.DisplayName);
            }

            return Task.CompletedTask;
        };
        var live = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);
        var dropped = SelfAlertFleetPassTests.MakeServer("example-sql-02", connected: true);
        dropped.LastKnownRuntime = dropped.Runtime;
        dropped.Runtime = null;

        Assert.True(worker.TryStartSelfAlertPass([live, dropped], TestContext.Current.CancellationToken));
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);

        Assert.Equal(["example-sql-01"], pileup);
    }

    /// <summary>
    /// The pass makes store reads only (ruling 4): it names no collector, no body and no msdb read. The body reads the
    /// two msdb facts AFTER its collectors, into the per-server cache the engine's fetcher serves, and runs no alert or
    /// pileup call. A source-shape pin, RED at the base commit (where the body ran both calls after the collectors and
    /// the pass ran neither).
    /// </summary>
    [Fact]
    public void ThePassMakesNoMonitoredServerCall_AndTheBodyFillsTheMsdbCacheAfterTheCollectors()
    {
        var source = ServerConnectBackoffTests.ReadWorkerSource();
        var pass = PassOf(source);
        foreach (var forbidden in new[]
        {
            "FetchFailedJobsAsync", "FetchAgentJobStepNamesAsync", "RefreshMsdbCacheAsync", "RunDueCollectorsAsync",
            "ProcessServerSweepAsync", "TryConnectAsync", "ConnectionString",
        })
        {
            Assert.DoesNotContain(forbidden, pass, StringComparison.Ordinal);
        }

        var body = BodyOf(source);
        var collectors = body.IndexOf("await RunDueCollectorsAsync(server, runner", StringComparison.Ordinal);
        var refresh = body.IndexOf("await RefreshMsdbCacheAsync(server", StringComparison.Ordinal);
        Assert.True(collectors > 0 && refresh > collectors, "the msdb cache refresh must follow the collectors in the body");
        foreach (var gone in new[] { "EvaluateAlertsAsync", "EvaluateSameStatementPileupAsync", "NextAlertSweep", "NextPileupSweep" })
        {
            Assert.DoesNotContain(gone, body, StringComparison.Ordinal);
        }

        /* The engine's two live msdb feeds are the cache servers, never the live reads. */
        Assert.Contains("Task.FromResult(ServeFailedJobsFromCache(servers, serverKey, lookbackMinutes))", source, StringComparison.Ordinal);
        Assert.Contains("Task.FromResult(ServeStepNamesFromCache(servers, serverKey, keys))", source, StringComparison.Ordinal);
    }

    /// <summary>
    /// The cache serves the engine's failed-jobs feed with no I/O (the server's host here does not resolve, so a live
    /// read would throw or hang), records the lookback the body should read with, and degrades to an empty list once
    /// the cached list is older than ten minutes or when nothing has been read yet.
    /// </summary>
    [Fact]
    public void TheMsdbCache_ServesTheEngineWithNoIo_AndDegradesToEmptyWhenOldOrAbsent()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);
        var servers = new List<DarlingWorker.ServerLoopState> { server };
        var key = server.Runtime!.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        /* Nothing read yet: empty, and the lookback is recorded so the body's next refresh reads with it. */
        Assert.Empty(worker.ServeFailedJobsFromCache(servers, key, 60));
        Assert.Equal(60, server.FailedJobsLookbackWanted);

        var job = new FailedJobInfo { JobName = "example nightly job", RunDateTime = DateTime.UtcNow };
        server.FailedJobsCache = new DarlingWorker.MsdbCacheEntry(DateTime.UtcNow.AddMinutes(-9), [job]);
        var fresh = worker.ServeFailedJobsFromCache(servers, key, 45);
        Assert.Equal("example nightly job", Assert.Single(fresh).JobName);
        Assert.Equal(45, server.FailedJobsLookbackWanted);

        server.FailedJobsCache = new DarlingWorker.MsdbCacheEntry(DateTime.UtcNow.AddMinutes(-11), [job]);
        Assert.Empty(worker.ServeFailedJobsFromCache(servers, key, 45));

        /* A server key nobody owns is an empty answer, not a throw. */
        Assert.Empty(worker.ServeFailedJobsFromCache(servers, "999999", 45));
    }

    /// <summary>The step-name resolver answers from the cache and marks an unresolved key as wanted for the body.</summary>
    [Fact]
    public void TheStepNameCache_AnswersWhatItHas_AndMarksTheRestWantedForTheBodysNextRefresh()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);
        var servers = new List<DarlingWorker.ServerLoopState> { server };
        var key = server.Runtime!.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var known = new AgentJobStepKey(new Guid("00000000-0000-0000-0000-000000000001"), 1);
        var unknown = new AgentJobStepKey(new Guid("00000000-0000-0000-0000-000000000002"), 2);
        server.StepNamesCache[known] = new AgentJobStepNames("example job", "example step");

        var found = worker.ServeStepNamesFromCache(servers, key, [known, unknown]);

        Assert.Single(found);
        Assert.True(found.ContainsKey(known));
        Assert.True(server.StepNamesWanted.ContainsKey(unknown));
        Assert.False(server.StepNamesWanted.ContainsKey(known));
    }

    /// <summary>
    /// Without a runtime-check ahead of the seam the dropped-server test above would pass on a pass that evaluated a
    /// never-connected server too; pin the production shape: the alert step reads <c>AlertRuntime</c> before it calls
    /// either the seam or the engine, and the engine call is the one that carries the engine and the config.
    /// </summary>
    [Fact]
    public void TheAlertStep_ChecksTheLastKnownRuntimeBeforeTheSeamAndTheEngine()
    {
        var pass = PassOf(ServerConnectBackoffTests.ReadWorkerSource());
        var runtimeCheck = pass.IndexOf("server.AlertRuntime is not null", StringComparison.Ordinal);
        var seam = pass.IndexOf("AlertServerOverride is { } evaluateAlerts", StringComparison.Ordinal);
        var engine = pass.IndexOf("EvaluateAlertsAsync(engine!, server, config!", StringComparison.Ordinal);
        Assert.True(runtimeCheck > 0 && seam > runtimeCheck && engine > seam, "the runtime test must come first, then the seam, then the engine");
        Assert.DoesNotContain("server.Runtime is null", pass.Substring(runtimeCheck, engine - runtimeCheck), StringComparison.Ordinal);
    }

    /// <summary>
    /// Collection Stopped never waits for alert reads (#5642): the self-alert step for every server ends, and its
    /// single-flight slot frees, while the engine's reads for the same tick are still running. A slow engine read (held
    /// open here) must not delay the next self-alert pass, which starts and runs at once. RED at the head before the
    /// split, where the engine reads sat inside the self-alert pass: the pass task stayed incomplete and the next tick
    /// started nothing.
    /// </summary>
    [Fact]
    public async Task ASlowEngineRead_DoesNotDelayTheNextSelfAlertPass()
    {
        var worker = SelfAlertFleetPassTests.MakeWorker();
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var selfAlerts = 0;
        var engineReads = 0;
        var engineStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseEngine = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.SelfAlertServerOverride = (_, _) => { Interlocked.Increment(ref selfAlerts); return Task.CompletedTask; };
        worker.AlertServerOverride = async (_, _) =>
        {
            Interlocked.Increment(ref engineReads);
            engineStarted.TrySetResult();
            await releaseEngine.Task;
        };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await engineStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        /* The engine read is open, and the self-alert step has ended and freed its slot. */
        var selfPass = worker.SelfAlertPassForTests;
        Assert.NotNull(selfPass);
        Assert.True(
            await SelfAlertFleetPassTests.BecomesTrueAsync(() => selfPass.IsCompleted),
            "the self-alert pass was still running while a slow engine read was open: Collection Stopped waits for alert reads");
        Assert.Equal(1, Volatile.Read(ref selfAlerts));

        /* Thirty seconds on, with the engine read still open: the next self-alert pass starts and judges the server. */
        now += TimeSpan.FromSeconds(30);
        server.NextSelfAlertSweep = DateTime.MinValue;
        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        Assert.True(
            await SelfAlertFleetPassTests.BecomesTrueAsync(() => Volatile.Read(ref selfAlerts) == 2),
            "the next self-alert pass did not run while the engine read was open");
        Assert.Equal(1, Volatile.Read(ref engineReads));

        releaseEngine.SetResult();
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 2);
    }

    /// <summary>
    /// The engine reads have their own single-flight slot (#5642): while one engine pass is still running, a later
    /// tick starts no second one, so a server's engine reads never overlap themselves, and it logs one Warning once the
    /// pass has outrun the 30 s cadence, however many ticks skip. Inside the cadence a skipped tick says nothing.
    /// </summary>
    [Fact]
    public async Task AnEnginePassThatOverruns_SkipsTheNextEnginePass_AndLogsOnce()
    {
        var logger = new CapturingTestLogger();
        var worker = SelfAlertFleetPassTests.MakeWorker(logger);
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var engineReads = 0;
        var engineStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseEngine = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.AlertServerOverride = async (_, _) =>
        {
            Interlocked.Increment(ref engineReads);
            engineStarted.TrySetResult();
            await releaseEngine.Task;
        };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await engineStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        /* Each tick waits for its own (instant) self-alert pass, so only the engine pass is ever running late. */
        now += TimeSpan.FromSeconds(20);
        server.NextAlertSweep = DateTime.MinValue;
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        await worker.SelfAlertPassForTests!.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(0, logger.CountAtLevel(LogLevel.Warning));

        now += TimeSpan.FromSeconds(50);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        await worker.SelfAlertPassForTests!.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        now += TimeSpan.FromSeconds(15);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        await worker.SelfAlertPassForTests!.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        Assert.Contains("alert engine pass has been running for 70s", logger.Joined);
        Assert.Equal(1, Volatile.Read(ref engineReads));

        releaseEngine.SetResult();
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);
    }

    /// <summary>
    /// #10164: one pass that keeps overrunning past <see cref="PassOverrunThrottle.MinGap"/> gets a second Warning that
    /// counts it once (the still-running pass is the one pass in the new window), not "0 pass(es)", and its longest is
    /// the running time. Ticks inside the gap and a repeat tick of the same pass add no second count.
    /// </summary>
    [Fact]
    public void OnePassThatOutlastsTheGap_GetsASecondWarningCountingItOnce()
    {
        var throttle = new PassOverrunThrottle();
        var start = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        throttle.PassStarted();

        Assert.True(throttle.RecordOverrun(TimeSpan.FromSeconds(40), start + TimeSpan.FromSeconds(40), out var passes, out var longest));
        Assert.Equal(1, passes);
        Assert.Equal(TimeSpan.FromSeconds(40), longest);

        Assert.False(throttle.RecordOverrun(TimeSpan.FromMinutes(30), start + TimeSpan.FromMinutes(30), out _, out _));

        var later = start + PassOverrunThrottle.MinGap + TimeSpan.FromMinutes(1);
        var runningFor = later - start;
        Assert.True(throttle.RecordOverrun(runningFor, later, out passes, out longest));
        Assert.Equal(1, passes);
        Assert.Equal(runningFor, longest);
    }

    /// <summary>
    /// The two passes split the store pool's alert share between them (#5642): their widths add up to
    /// <see cref="DarlingWorker.SelfAlertPassWidthFor"/> (one each at the smallest width), so running side by side
    /// they still leave half of the reserve for the web viewer and the MCP tools.
    /// </summary>
    [Theory]
    [InlineData(null, 1)]
    [InlineData(null, 2)]
    [InlineData(null, 4)]
    [InlineData(null, 16)]
    [InlineData(24, 9)]
    [InlineData(100, 16)]
    [InlineData(100, 1)]
    public void TheSelfAlertAndEnginePassWidths_ShareTheAlertBudget(int? pool, int sweepWidth)
    {
        var budget = DarlingWorker.SelfAlertPassWidthFor(pool, sweepWidth);
        var self = DarlingWorker.SelfAlertStepWidthFor(pool, sweepWidth);
        var engine = DarlingWorker.AlertEnginePassWidthFor(pool, sweepWidth);

        Assert.True(self >= 1 && engine >= 1);
        Assert.True(self + engine <= Math.Max(2, budget), $"width {sweepWidth}: {self} + {engine} is over the budget {budget}");
    }

    /// <summary>
    /// #10164: the engine pass's overrun clock starts when its own work starts, not before its wait on the tick's
    /// self-alert step. The step is held open for 40 s (its own line reports that), then released, and the engine pass
    /// runs 10 s: no engine overrun. 35 s into its own work it does overrun, and the line says 35 s. RED before, when the
    /// clock started at launch and the engine warned at 40 s, then said 75 s.
    /// </summary>
    [Fact]
    public async Task TheEnginePassClock_StartsAfterItsWaitOnTheSelfAlertStep()
    {
        var logger = new CapturingTestLogger();
        var worker = SelfAlertFleetPassTests.MakeWorker(logger);
        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        worker.SelfAlertPassClock = () => now;
        var stepStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var engineStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseEngine = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        worker.SelfAlertServerOverride = async (_, _) =>
        {
            stepStarted.TrySetResult();
            await releaseStep.Task;
        };
        worker.AlertServerOverride = async (_, _) =>
        {
            engineStarted.TrySetResult();
            await releaseEngine.Task;
        };
        var server = SelfAlertFleetPassTests.MakeServer("example-sql-01", connected: true);

        Assert.True(worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken));
        await stepStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        now += TimeSpan.FromSeconds(40);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        Assert.DoesNotContain("alert engine pass has been running", logger.Joined);

        releaseStep.SetResult();
        await engineStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        now += TimeSpan.FromSeconds(10);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        Assert.DoesNotContain("alert engine pass has been running", logger.Joined);

        now += TimeSpan.FromSeconds(25);
        worker.TryStartSelfAlertPass([server], TestContext.Current.CancellationToken);
        Assert.Contains("alert engine pass has been running for 35s", logger.Joined);

        releaseEngine.SetResult();
        await SelfAlertFleetPassTests.WaitForPassToEndAsync(worker, 1);
    }
}
