/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10096: a family that is still reading when the budget of <c>get_analysis_facts</c> or <c>compare_analysis</c> ends
/// is stopped and named, and the families that finished are the answer. A comparison takes a family one window left out
/// from the other window too, so no fact of it is a row. The budget here is one no read reaches by the clock, and its end
/// is a token the test fires by hand once the reads it wants finished have finished and the held one has started. The
/// held read never finishes by itself, so the reply can only come from a read the budget stopped, and no assert waits on
/// a clock: the limit only bounds a run that hangs.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalysisReadsHeldFamilyLiveTests
{
    [Fact]
    public async Task GetAnalysisFacts_WithAFamilyStillReadingWhenTheBudgetEnds_NamesIt_AndAnswersWithEveryOtherFamily()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            using var budgetEnds = new CancellationTokenSource();
            var families = new TimeBudgetFamilies(holds: static _ => true, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
            service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

            var reply = DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                await Task.WhenAll(families.HeldReadStarted.Task, families.QuickReadsBesideTheHeldOneFinished.Task)
                    .WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.False(reply.IsCompleted);

                budgetEnds.Cancel();

                using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
                var entry = Assert.Single(TimeBudgetStore.LeftOut(doc.RootElement, "families_left_out"));
                Assert.Equal(TimeBudgetFamilies.HeldFamily, entry.GetProperty("family").GetString());
                Assert.Equal(FamilyTimeBudget.Reason, entry.GetProperty("reason").GetString());
                Assert.Equal(TimeBudgetStore.Generous.TotalSeconds, entry.GetProperty("budget_seconds").GetDouble());
                Assert.Contains(
                    FamilyTimeBudget.Describe([TimeBudgetFamilies.HeldFamily], TimeBudgetStore.Generous)!,
                    doc.RootElement.GetProperty("caveat").GetString()!,
                    StringComparison.Ordinal);

                Assert.Equal(
                    new[] { TimeBudgetFamilies.QuickKey, TimeBudgetFamilies.OtherKey }.Order(StringComparer.Ordinal),
                    TimeBudgetStore.FactKeys(doc.RootElement).Order(StringComparer.Ordinal));
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
            }
            finally
            {
                families.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// The family is held in the baseline window only, and the comparison window read it to its end. The reply names the
    /// family and the window, holds no row of it, and counts nothing as new, worse, better or resolved.
    /// </summary>
    [Fact]
    public async Task CompareAnalysis_WithAFamilyHeldInTheBaselineWindowOnly_TakesItOutOfBothWindows_AndNamesTheWindow()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            /* The comparison window ends now and the baseline window a day before it. */
            var between = DateTime.UtcNow.AddHours(-12);
            await AssertHeldInOneWindowAsync(
                postgres, asOf: null, holds: context => context.TimeRangeEnd < between,
                new ComparisonFamilyCuts([TimeBudgetFamilies.HeldFamily], [TimeBudgetFamilies.HeldFamily], [], TimeBudgetStore.Generous),
                "the baseline window left out held_thing.", "the comparison window left out", ct);
        });
    }

    /// <summary>The mirror, on a comparison anchored in the past: the family is held in the comparison window only.</summary>
    [Fact]
    public async Task CompareAnalysis_WithAFamilyHeldInTheComparisonWindowOnly_TakesItOutOfBothWindows_AndNamesTheWindow()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var (anchor, asOf) = TimeBudgetStore.SixHoursBack();
            var between = anchor.AddHours(-12);
            await AssertHeldInOneWindowAsync(
                postgres, asOf, holds: context => context.TimeRangeEnd > between,
                new ComparisonFamilyCuts([TimeBudgetFamilies.HeldFamily], [], [TimeBudgetFamilies.HeldFamily], TimeBudgetStore.Generous),
                "the comparison window left out held_thing.", "the baseline window left out", ct);
        });
    }

    private static async Task AssertHeldInOneWindowAsync(
        NpgsqlDataSource postgres, string? asOf, Func<AnalysisContext, bool> holds,
        ComparisonFamilyCuts expected, string namesTheWindow, string doesNotNameTheOther, CancellationToken ct)
    {
        using var budgetEnds = new CancellationTokenSource();
        var families = new TimeBudgetFamilies(holds, onlyTheHeldFamilyReadsUnderTheDeadline: false);
        var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
        service.OnDemandFamilyBudgetEndsWith = budgetEnds.Token;

        var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, as_of: asOf, cancellationToken: ct);
        try
        {
            /* The other window has read every family, the held family among them, and the held window has read all but it. */
            await Task.WhenAll(families.HeldReadStarted.Task, families.QuickReadsBesideTheHeldOneFinished.Task, families.FreeWindowRead.Task)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            Assert.False(reply.IsCompleted);

            budgetEnds.Cancel();

            using var doc = JsonDocument.Parse(await reply.WaitAsync(TimeBudgetStore.Limit, ct));
            var entry = Assert.Single(TimeBudgetStore.LeftOut(doc.RootElement, "families_left_out"));
            Assert.Equal(TimeBudgetFamilies.HeldFamily, entry.GetProperty("family").GetString());
            Assert.Equal(FamilyTimeBudget.Reason, entry.GetProperty("reason").GetString());
            Assert.Equal(TimeBudgetStore.Generous.TotalSeconds, entry.GetProperty("budget_seconds").GetDouble());

            var caveat = doc.RootElement.GetProperty("caveat").GetString()!;
            Assert.Contains(FamilyTimeBudget.DescribeComparison(expected)!, caveat, StringComparison.Ordinal);
            Assert.Contains(namesTheWindow, caveat, StringComparison.Ordinal);
            Assert.DoesNotContain(doesNotNameTheOther, caveat, StringComparison.Ordinal);

            /* Neither window holds a fact of the family, the window that read it included. */
            Assert.Equal(2, doc.RootElement.GetProperty("baseline").GetProperty("fact_count").GetInt32());
            Assert.Equal(2, doc.RootElement.GetProperty("comparison").GetProperty("fact_count").GetInt32());
            Assert.Equal(
                new[] { TimeBudgetFamilies.QuickKey, TimeBudgetFamilies.OtherKey }.Order(StringComparer.Ordinal),
                TimeBudgetStore.ComparedKeys(doc.RootElement).Order(StringComparer.Ordinal));

            /* So it is not a new issue, a resolved one, or a move in either direction, and the facts both windows read
               are scored without it on both sides. */
            var summary = doc.RootElement.GetProperty("summary");
            Assert.Equal(0, summary.GetProperty("new_issues").GetInt32());
            Assert.Equal(0, summary.GetProperty("resolved_issues").GetInt32());
            Assert.Equal(0, summary.GetProperty("worse").GetInt32());
            Assert.Equal(0, summary.GetProperty("better").GetInt32());
            var quick = Assert.Single(doc.RootElement.GetProperty("facts").EnumerateArray().ToList(),
                row => row.GetProperty("key").GetString() == TimeBudgetFamilies.QuickKey);
            Assert.Equal(ComparisonBanding.StatusStable, quick.GetProperty("status").GetString());
            Assert.Equal(quick.GetProperty("baseline_severity").GetDouble(), quick.GetProperty("comparison_severity").GetDouble());
        }
        finally
        {
            families.Release.TrySetResult();
            await reply.WaitAsync(TimeBudgetStore.Limit, ct);
        }
    }
}
