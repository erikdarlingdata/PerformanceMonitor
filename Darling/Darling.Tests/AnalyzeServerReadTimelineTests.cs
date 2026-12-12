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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: an on-demand pass records, for each fact family and each anomaly detector, whether it started, when (from the start
/// of the call) and how long it took, so a left-out entry can say whether the read was cut part way or never had a slot, and a
/// pass that ran past its budget logs one line naming each. The deadline here is a token the test fires by hand while the reads
/// are held, so no test waits on a clock.
/// </summary>
public sealed class AnalyzeServerReadTimelineTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(3);

    private readonly TaskCompletionSource _heldAStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _heldBStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _queuedCalls;

    private async Task CollectHeldAlphaFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        _heldAStarted.TrySetResult();
        await Task.Delay(Timeout.Infinite, context.CancellationToken);
    }

    private async Task CollectHeldBetaFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        _heldBStarted.TrySetResult();
        await Task.Delay(Timeout.Infinite, context.CancellationToken);
    }

    private readonly TaskCompletionSource _faultThrown = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /* Takes its slot, waits until the sibling has its own, then faults. */
    private async Task CollectFaultingDeltaFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        await _heldBStarted.Task;
        _faultThrown.TrySetResult();
        throw new InvalidOperationException("planted family fault");
    }

    private async Task CollectRunsUntilFaultEpsilonFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        _heldBStarted.TrySetResult();
        await _faultThrown.Task;
    }

    private Task CollectQueuedGammaFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        Interlocked.Increment(ref _queuedCalls);
        return Task.CompletedTask;
    }

    private static string Name(string method) => CollectionFailure.FamilyOf(method);

    private static JsonNode Entry(JsonObject reply, string family) =>
        reply["families_left_out"]!.AsArray().Single(e => e!["family"]!.GetValue<string>() == family)!;

    [Fact]
    public async Task AtWidthTwo_AFamilyQueuedBehindTwoRunningOnes_ReportsStartedFalse_AndTheRunningOnesReportTrue()
    {
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext { FamilyParallelism = 2, FamilyDeadline = deadline.Token, FamilyBudget = Budget, ReadTimeline = timeline };

        var pass = PgFactCollector.RunFamiliesAsync(
            context, [], [CollectHeldAlphaFactsAsync, CollectHeldBetaFactsAsync, CollectQueuedGammaFactsAsync]);
        await _heldAStarted.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        await _heldBStarted.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(0, _queuedCalls);
        var reply = Assert.IsType<JsonObject>(
            FamilyTimeBudget.Attach(new { status = "findings" }, context.FamiliesLeftOutForTime, Budget, JsonSerializerOptions.Default, timeline));
        Assert.True(Entry(reply, Name(nameof(CollectHeldAlphaFactsAsync)))["started"]!.GetValue<bool>());
        Assert.True(Entry(reply, Name(nameof(CollectHeldBetaFactsAsync)))["started"]!.GetValue<bool>());
        Assert.False(Entry(reply, Name(nameof(CollectQueuedGammaFactsAsync)))["started"]!.GetValue<bool>());

        /* Every existing field of an entry is kept. */
        var gamma = Entry(reply, Name(nameof(CollectQueuedGammaFactsAsync)));
        Assert.Equal(FamilyTimeBudget.Reason, gamma["reason"]!.GetValue<string>());
        Assert.Equal(3.0, gamma["budget_seconds"]!.GetValue<double>());
        Assert.NotNull(gamma["read_it_with"]);

        var timings = timeline.Snapshot();
        Assert.Equal(3, timings.Count);
        Assert.All(timings.Where(t => t.Started), t => Assert.True(t.StoppedAtDeadline && t.StartOffsetMs >= 0 && t.ElapsedMs >= 0));
        Assert.Null(timings.Single(t => !t.Started).StartOffsetMs);
    }

    [Fact]
    public async Task AFamilyThatFinishesInsideTheBudget_IsRecordedStartedWithItsTime_AndNoLineIsLogged()
    {
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing");
        var logger = new CapturingTestLogger();
        var service = new DarlingAnalysisService(postgres, logger: logger);
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext
        {
            ServerName = "test", FamilyParallelism = 2, FamilyDeadline = deadline.Token, FamilyBudget = Budget, ReadTimeline = timeline
        };

        await PgFactCollector.RunFamiliesAsync(context, [], [CollectQueuedGammaFactsAsync])
            .WaitAsync(Limit, TestContext.Current.CancellationToken);
        service.LogReadTimelineWhenOverBudget(context);

        var timing = Assert.Single(timeline.Snapshot());
        Assert.True(timing.Started);
        Assert.False(timing.StoppedAtDeadline);
        Assert.NotNull(timing.StartOffsetMs);
        Assert.NotNull(timing.ElapsedMs);
        Assert.Empty(logger.Lines);
    }

    [Fact]
    public async Task APassThatRanPastItsBudget_LogsOneInformationLine_NamingEachFamily()
    {
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing");
        var logger = new CapturingTestLogger();
        var service = new DarlingAnalysisService(postgres, logger: logger);
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext
        {
            ServerName = "test", FamilyParallelism = 2, FamilyDeadline = deadline.Token, FamilyBudget = Budget, ReadTimeline = timeline
        };

        var pass = PgFactCollector.RunFamiliesAsync(
            context, [], [CollectHeldAlphaFactsAsync, CollectHeldBetaFactsAsync, CollectQueuedGammaFactsAsync]);
        await _heldAStarted.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        await _heldBStarted.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);
        service.LogReadTimelineWhenOverBudget(context);

        var line = Assert.Single(logger.Lines);
        Assert.StartsWith("Information:", line, StringComparison.Ordinal);
        Assert.Contains($"{Name(nameof(CollectHeldAlphaFactsAsync))} started at", line, StringComparison.Ordinal);
        Assert.Contains("stopped at the deadline", line, StringComparison.Ordinal);
        Assert.Contains($"{Name(nameof(CollectQueuedGammaFactsAsync))} not started", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFamilyFaultAtWidthTwo_HoldingBackAQueuedFamily_LogsNoLine_WhenNoDeadlineFired()
    {
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing");
        var logger = new CapturingTestLogger();
        var service = new DarlingAnalysisService(postgres, logger: logger);
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext
        {
            ServerName = "test", FamilyParallelism = 2, FamilyDeadline = deadline.Token, FamilyBudget = Budget, ReadTimeline = timeline
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => PgFactCollector.RunFamiliesAsync(
            context, [], [CollectFaultingDeltaFactsAsync, CollectRunsUntilFaultEpsilonFactsAsync, CollectQueuedGammaFactsAsync])
            .WaitAsync(Limit, TestContext.Current.CancellationToken));
        service.LogReadTimelineWhenOverBudget(context);

        Assert.Equal(0, _queuedCalls);
        Assert.False(timeline.Snapshot().Single(t => t.Name == Name(nameof(CollectQueuedGammaFactsAsync))).Started);
        Assert.Empty(logger.Lines);
    }

    [Fact]
    public async Task AnOnDemandPassWithNoBaselineYet_LogsNoLine()
    {
        /* The gate read fails against this store and reads as no baseline, the same answer a server with no history gets. */
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing");
        var logger = new CapturingTestLogger();
        var service = new DarlingAnalysisService(postgres, logger: logger);
        var detector = new PgAnomalyDetector(postgres, new PgBaselineProvider(postgres));
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext
        {
            ServerName = "test", DetectorDeadline = deadline.Token, DetectorBudget = Budget, ReadTimeline = timeline
        };

        var anomalies = await detector.DetectAnomaliesAsync(context).WaitAsync(Limit, TestContext.Current.CancellationToken);
        service.LogReadTimelineWhenOverBudget(context);

        Assert.Empty(anomalies);
        Assert.Empty(context.DetectorsLeftOutForTime);
        Assert.Empty(logger.Lines);
    }

    /// <summary>Three planted detectors, named the way the real ones are.</summary>
    private sealed class Planted
    {
        public TaskCompletionSource HeldStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task DetectFirstAnomalies(AnalysisContext context, List<Fact> facts) => Task.CompletedTask;

        public async Task DetectHeldReadAnomalies(AnalysisContext context, List<Fact> facts)
        {
            HeldStarted.TrySetResult();
            await Task.Delay(Timeout.Infinite, context.CancellationToken);
        }

        public Task DetectLastAnomalies(AnalysisContext context, List<Fact> facts) => Task.CompletedTask;

        public Func<AnalysisContext, List<Fact>, Task>[] All => [DetectFirstAnomalies, DetectHeldReadAnomalies, DetectLastAnomalies];
    }

    [Fact]
    public async Task ADetectorCutPartWay_ReportsStartedTrue_AndOneNeverStarted_ReportsFalse()
    {
        await using var postgres = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Database=nothing");
        var detector = new PgAnomalyDetector(postgres, new PgBaselineProvider(postgres));
        using var deadline = new CancellationTokenSource();
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        var context = new AnalysisContext { DetectorDeadline = deadline.Token, DetectorBudget = Budget, ReadTimeline = timeline };
        var planted = new Planted();

        var run = detector.RunDetectorsAsync(context, [], planted.All, 1);
        await planted.HeldStarted.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await run.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(new[] { "held_read", "last" }, context.DetectorsLeftOutForTime);
        var cuts = new StageTimeCuts(context.DetectorsLeftOutForTime, Budget, [], null) { Timeline = timeline };
        var reply = Assert.IsType<JsonObject>(StageTimeBudget.Attach(new { status = "findings" }, cuts, JsonSerializerOptions.Default));
        var entries = reply["detectors_left_out"]!.AsArray();
        Assert.True(entries.Single(e => e!["detector"]!.GetValue<string>() == "held_read")!["started"]!.GetValue<bool>());
        Assert.False(entries.Single(e => e!["detector"]!.GetValue<string>() == "last")!["started"]!.GetValue<bool>());
        Assert.All(entries, e => Assert.Equal(StageTimeBudget.Reason, e!["reason"]!.GetValue<string>()));
    }

    [Fact]
    public void AnEntryWithNoTimeline_KeepsItsFieldsAndAddsNoStarted()
    {
        var reply = Assert.IsType<JsonObject>(
            FamilyTimeBudget.Attach(new { status = "findings" }, ["bad_actor"], Budget, JsonSerializerOptions.Default));
        var entry = reply["families_left_out"]!.AsArray().Single()!.AsObject();
        Assert.False(entry.ContainsKey("started"));
        Assert.Equal("bad_actor", entry["family"]!.GetValue<string>());
    }
}
