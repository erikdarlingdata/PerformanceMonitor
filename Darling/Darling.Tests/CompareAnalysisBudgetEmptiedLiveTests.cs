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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11813: a <c>compare_analysis</c> whose two windows hold no fact once the families the time budget left out are taken
/// out of both says which kind of nothing it is. Every family left out: the budget is the only cause, so the reply does not
/// say no facts were collected and does not send the reader to the collection log. Some left out and the families that
/// finished held no facts: both causes. No family left out: the reply is the no-facts-collected one, field for field. The
/// cause is the reply's <c>empty_because</c> field, and each assert reads fields. The stand-in collector runs three real
/// families through the family stage, and a held family waits on the token its context hands it until the test fires the end
/// of the budget by hand, so no assert waits on a clock: <see cref="TimeBudgetStore.Limit"/> only bounds a run that hangs.
/// </summary>
[Collection("live-postgres")]
public sealed class CompareAnalysisBudgetEmptiedLiveTests
{
    private static readonly string[] AllThree = [BudgetedFamilies.Alpha, BudgetedFamilies.Beta, BudgetedFamilies.Gamma];

    /// <summary>
    /// Every family is held in the baseline window, and the comparison window reads all three to their end. Each is left out of
    /// the baseline window, so each is taken out of the comparison window too and both windows hold no fact. The cause is the
    /// time budget alone, and the lead does not point at the collection log.
    /// </summary>
    [Fact]
    public async Task EveryFamilyLeftOutOfOneWindow_AnswersUnavailable_WithTheTimeBudgetAsItsOnlyCause_AndNamesEveryFamily()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            /* The comparison window ends now and the baseline window a day before it. */
            var between = DateTime.UtcNow.AddHours(-12);
            var collector = new BudgetedFamilies(holds: (context, _) => context.TimeRangeEnd < between, emitsFacts: true);
            using var budgetEnds = new CancellationTokenSource();
            var service = ServiceOver(postgres, collector, TimeBudgetStore.Generous);
            service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

            var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                await Task.WhenAll(collector.HeldReadStarted.Task, collector.FreeWindowRead.Task).WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
                var root = doc.RootElement;
                Assert.Equal("unavailable", root.GetProperty("status").GetString());
                Assert.Equal(AllThree, TimeBudgetStore.Names(root, "families_left_out", "family"));
                Assert.All(TimeBudgetStore.LeftOut(root, "families_left_out"), entry =>
                {
                    Assert.Equal(FamilyTimeBudget.Reason, entry.GetProperty("reason").GetString());
                    Assert.Equal(TimeBudgetStore.Generous.TotalSeconds, entry.GetProperty("budget_seconds").GetDouble());
                });

                Assert.Equal(new[] { FamilyTimeBudget.Reason }, Causes(root));

                var message = root.GetProperty("message").GetString()!;
                var cuts = new ComparisonFamilyCuts(AllThree, AllThree, [], TimeBudgetStore.Generous);
                Assert.Contains(FamilyTimeBudget.DescribeComparison(cuts)!, message, StringComparison.Ordinal);
                Assert.All(AllThree, family => Assert.Contains(family, message, StringComparison.Ordinal));
                Assert.DoesNotContain("get_collection_log", message, StringComparison.Ordinal);
            }
            finally
            {
                collector.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// The baseline window holds two families and the comparison window holds the third, so each window finishes a family
    /// and every family is left out of one window. The cause is still the time budget alone and all three are named.
    /// </summary>
    [Fact]
    public async Task EveryFamilyLeftOutAcrossTwoWindows_EachWindowFinishingOne_AnswersWithTheTimeBudgetAsItsOnlyCause()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var between = DateTime.UtcNow.AddHours(-12);
            var collector = new BudgetedFamilies(
                holds: (context, family) => context.TimeRangeEnd < between ? family != BudgetedFamilies.Gamma : family == BudgetedFamilies.Gamma,
                emitsFacts: true,
                heldReadsExpected: 3,
                freeReadsExpected: 3);
            using var budgetEnds = new CancellationTokenSource();
            var service = ServiceOver(postgres, collector, TimeBudgetStore.Generous);
            service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

            var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                await Task.WhenAll(collector.AllHeldReadsStarted.Task, collector.AllFreeReadsFinished.Task).WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
                var root = doc.RootElement;
                Assert.Equal("unavailable", root.GetProperty("status").GetString());
                Assert.Equal(AllThree, TimeBudgetStore.Names(root, "families_left_out", "family"));
                Assert.Equal(new[] { FamilyTimeBudget.Reason }, Causes(root));

                var cuts = new ComparisonFamilyCuts(
                    AllThree, [BudgetedFamilies.Alpha, BudgetedFamilies.Beta], [BudgetedFamilies.Gamma], TimeBudgetStore.Generous);
                Assert.Contains(FamilyTimeBudget.DescribeComparison(cuts)!, root.GetProperty("message").GetString()!, StringComparison.Ordinal);
            }
            finally
            {
                collector.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// One family is held in the baseline window and the other two finish with no fact in both windows. The budget left
    /// one family out, and the ones that finished held no facts, so the reply carries both causes.
    /// </summary>
    [Fact]
    public async Task SomeFamiliesLeftOut_AndTheFinishedOnesEmpty_ReportsBothCauses()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var between = DateTime.UtcNow.AddHours(-12);
            var collector = new BudgetedFamilies(
                holds: (context, family) => family == BudgetedFamilies.Alpha && context.TimeRangeEnd < between, emitsFacts: false);
            using var budgetEnds = new CancellationTokenSource();
            var service = ServiceOver(postgres, collector, TimeBudgetStore.Generous);
            service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

            var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                await Task.WhenAll(collector.HeldReadStarted.Task, collector.OthersBesideTheHeldOneFinished.Task, collector.FreeWindowRead.Task)
                    .WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
                var root = doc.RootElement;
                Assert.Equal("unavailable", root.GetProperty("status").GetString());
                Assert.Equal(new[] { BudgetedFamilies.Alpha }, TimeBudgetStore.Names(root, "families_left_out", "family"));
                Assert.Equal(new[] { FamilyTimeBudget.Reason, "no_facts_collected" }, Causes(root));

                var cuts = new ComparisonFamilyCuts([BudgetedFamilies.Alpha], [BudgetedFamilies.Alpha], [], TimeBudgetStore.Generous);
                Assert.Contains(FamilyTimeBudget.DescribeComparison(cuts)!, root.GetProperty("message").GetString()!, StringComparison.Ordinal);
            }
            finally
            {
                collector.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// No family is left out and none holds a fact: the reply has no <c>empty_because</c> and no <c>families_left_out</c>, carries
    /// the fields it always carried, and is the same reply whether the call ran under a budget or without one.
    /// </summary>
    [Fact]
    public async Task WithNoFamilyLeftOut_AndNoFactsCollected_TheReplyIsTheNoFactsReply()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var (_, asOf) = TimeBudgetStore.SixHoursBack();
            var replies = new List<string>();
            foreach (var budget in new TimeSpan?[] { TimeBudgetStore.Generous, null })
            {
                var collector = new BudgetedFamilies(holds: static (_, _) => false, emitsFacts: false);
                replies.Add(await DarlingMcpTools.CompareAnalysis(
                    ServiceOver(postgres, collector, budget), postgres, TimeBudgetStore.SqlServerName, as_of: asOf, cancellationToken: ct)
                    .WaitAsync(TimeBudgetStore.Limit, ct));
            }

            Assert.Equal(replies[0], replies[1]);

            using var doc = JsonDocument.Parse(replies[0]);
            var root = doc.RootElement;
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Equal(new[] { "status", "message", "hints" }, root.EnumerateObject().Select(p => p.Name).ToArray());
            Assert.Equal(
                new[]
                {
                    "server", "baseline_start", "baseline_end", "comparison_start", "comparison_end", "baseline_coverage",
                    "comparison_coverage", "baseline_secondary_replica_note", "comparison_secondary_replica_note"
                },
                root.GetProperty("hints").EnumerateObject().Select(p => p.Name).ToArray());
        });
    }

    /// <summary>
    /// #11817: a PostgreSQL target runs only its queries and io families under the budget. Both are held past it in both windows
    /// and the other families finish with no fact, so the reply carries both causes and keeps the collection log pointer.
    /// </summary>
    [Fact]
    public async Task APostgresTarget_WithBothBudgetedFamiliesLeftOut_AndTheOthersEmpty_ReportsBothCauses()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var collector = new PgTargetBudgetedFamilies();
            using var budgetEnds = new CancellationTokenSource();
            var service = new DarlingAnalysisService(
                postgres, pgTargetCollectorWrapper: _ => collector, pgTargetDetectorWrapper: _ => new NoAnomalies())
            {
                OnDemandFamilyBudget = TimeBudgetStore.Generous,
                OnDemandDetectorBudget = null
            };
            service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

            var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.PgServerName, cancellationToken: ct);
            try
            {
                await collector.HeldReadsStarted.Task.WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
                var root = doc.RootElement;
                Assert.Equal("unavailable", root.GetProperty("status").GetString());
                Assert.Equal(new[] { "queries", "io" }, TimeBudgetStore.Names(root, "families_left_out", "family"));
                Assert.Equal(new[] { FamilyTimeBudget.Reason, "no_facts_collected" }, Causes(root));
                Assert.Contains("get_collection_log", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
            }
            finally
            {
                collector.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    private static string[] Causes(JsonElement root) =>
        root.GetProperty("hints").GetProperty("empty_because").EnumerateArray().Select(c => c.GetString()!).ToArray();

    private static DarlingAnalysisService ServiceOver(NpgsqlDataSource postgres, BudgetedFamilies collector, TimeSpan? familyBudget) =>
        new(postgres, sqlServerCollectorWrapper: _ => collector, sqlServerDetectorWrapper: _ => new NoAnomalies())
        {
            OnDemandFamilyBudget = familyBudget,
            OnDemandDetectorBudget = null
        };
}

/// <summary>
/// Stands in for the PostgreSQL-target fact collector (#11817). Its queries and io families run through the real family deadline
/// and wait on the test's release, so only the deadline ends them. It adds no fact. The queries read of each of the two windows
/// is counted, because the io read never starts once the deadline has passed.
/// </summary>
internal sealed class PgTargetBudgetedFamilies : IFactCollector
{
    private int _queriesReadsStarted;

    /// <summary>Set when the queries read of both windows has started.</summary>
    public TaskCompletionSource HeldReadsStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Ends a held read as a finished one.</summary>
    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        context.CollectionFamilyCount = 2;
        var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
        context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 4 };

        var facts = new List<Fact>();
        await PgTargetFactCollector.RunUnderTheFamilyDeadlineAsync(context, facts, async (c, _) =>
        {
            if (Interlocked.Increment(ref _queriesReadsStarted) == 2)
                HeldReadsStarted.TrySetResult();
            await Release.Task.WaitAsync(c.CancellationToken);
        }, PgTargetFactCollector.QueriesFamily);
        await PgTargetFactCollector.RunUnderTheFamilyDeadlineAsync(
            context, facts, (c, _) => Release.Task.WaitAsync(c.CancellationToken), PgTargetFactCollector.IoFamily);
        return facts;
    }
}

/// <summary>
/// Stands in for the SQL Server fact collector over an observed window (#11813). It runs three real families through the family
/// stage with the context the service built. A family <c>holds</c> names for a window waits on the token its context hands it,
/// so only the family deadline, the caller's stop or the test's release ends it. A family that finishes adds one fact when
/// <c>emitsFacts</c> is set.
/// </summary>
internal sealed class BudgetedFamilies(
    Func<AnalysisContext, string, bool> holds, bool emitsFacts, int heldReadsExpected = 0, int freeReadsExpected = 0) : IFactCollector
{
    private int _heldStarted;
    private int _freeFinished;

    /// <summary>Set when <c>heldReadsExpected</c> held reads have started, across both windows.</summary>
    public TaskCompletionSource AllHeldReadsStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Set when <c>freeReadsExpected</c> reads that were not held have finished, across both windows.</summary>
    public TaskCompletionSource AllFreeReadsFinished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal const string Alpha = "alpha_thing";
    internal const string Beta = "beta_thing";
    internal const string Gamma = "gamma_thing";

    private static readonly string[] Names = [Alpha, Beta, Gamma];

    private int _finishedBesideAHeldOne;

    /// <summary>Set when a held read has started.</summary>
    public TaskCompletionSource HeldReadStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Set when every family a window does not hold has finished, in a window that holds at least one.</summary>
    public TaskCompletionSource OthersBesideTheHeldOneFinished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Set when a window that holds no family has read all three.</summary>
    public TaskCompletionSource FreeWindowRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Ends a held read as a finished one.</summary>
    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private Task CollectAlphaThingFactsAsync(AnalysisContext context, List<Fact> facts) => ReadAsync(context, facts, Alpha);

    private Task CollectBetaThingFactsAsync(AnalysisContext context, List<Fact> facts) => ReadAsync(context, facts, Beta);

    private Task CollectGammaThingFactsAsync(AnalysisContext context, List<Fact> facts) => ReadAsync(context, facts, Gamma);

    private async Task ReadAsync(AnalysisContext context, List<Fact> facts, string family)
    {
        if (holds(context, family))
        {
            HeldReadStarted.TrySetResult();
            if (heldReadsExpected > 0 && Interlocked.Increment(ref _heldStarted) == heldReadsExpected)
                AllHeldReadsStarted.TrySetResult();
            await Release.Task.WaitAsync(context.CancellationToken);
        }
        else if (freeReadsExpected > 0)
        {
            if (Interlocked.Increment(ref _freeFinished) == freeReadsExpected)
                AllFreeReadsFinished.TrySetResult();
        }

        if (emitsFacts)
            facts.Add(new Fact { Source = "test", Key = "TB11813_" + family.ToUpperInvariant(), Value = 1 });

        var held = Names.Count(name => holds(context, name));
        if (held > 0 && !holds(context, family) && Interlocked.Increment(ref _finishedBesideAHeldOne) == Names.Length - held)
            OthersBesideTheHeldOneFinished.TrySetResult();
    }

    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        List<Func<AnalysisContext, List<Fact>, Task>> families =
        [
            CollectAlphaThingFactsAsync,
            CollectBetaThingFactsAsync,
            CollectGammaThingFactsAsync
        ];

        context.CollectionFamilyCount = families.Count;
        var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
        context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 4 };

        var collected = new List<Fact>();
        await PgFactCollector.RunFamiliesAsync(context, collected, families);

        if (!Names.Any(name => holds(context, name)))
            FreeWindowRead.TrySetResult();
        return collected;
    }
}
