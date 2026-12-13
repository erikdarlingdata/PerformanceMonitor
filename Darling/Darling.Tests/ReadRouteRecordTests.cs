/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: the call's timeline names the route each rollup family read took and why a read took raw, and the steps before the first family
/// read. These tests need no store: they build the timeline the way the pass does and read what the logged line says.
/// </summary>
public sealed class ReadRouteRecordTests
{
    private static ReadTimeline NewTimeline() => new(Stopwatch.GetTimestamp());

    [Fact]
    public void ARouteNote_IsOnTheFamilysTiming_AndOnTheLoggedLine()
    {
        var timeline = NewTimeline();
        timeline.Register(ReadTimeline.FamilyStage, ["query_stats", "procedure_stats"]);
        timeline.Started(ReadTimeline.FamilyStage, "query_stats");
        timeline.NoteRoute(ReadTimeline.FamilyStage, "query_stats", new RouteNote("totals", ReadRoute.Rollup, null, 4));
        timeline.NoteRoute(ReadTimeline.FamilyStage, "query_stats", new RouteNote("spill ranking", ReadRoute.Raw, ReadRoute.HoleInSpan, 7));
        timeline.Finished(ReadTimeline.FamilyStage, "query_stats", stoppedAtDeadline: true);
        timeline.Started(ReadTimeline.FamilyStage, "procedure_stats");
        timeline.NoteRoute(ReadTimeline.FamilyStage, "procedure_stats", new RouteNote(null, ReadRoute.Raw, ReadRoute.GuardTimedOut, 3012, 3009));
        timeline.Finished(ReadTimeline.FamilyStage, "procedure_stats", stoppedAtDeadline: true);

        var queryStats = timeline.Snapshot().Single(t => t.Name == "query_stats");
        Assert.Equal(new[] { ReadRoute.Rollup, ReadRoute.Raw }, queryStats.Routes!.Select(r => r.Route).ToArray());

        var line = timeline.DescribeOverBudget(TimeSpan.FromSeconds(3), null, 6, familyDeadlineFired: true, detectorDeadlineFired: false);
        Assert.NotNull(line);
        Assert.Contains("[totals: rollup, check 4 ms; spill ranking: raw (an hour inside the span is not whole), check 7 ms]", line, StringComparison.Ordinal);
        Assert.Contains("[raw (count guard timed out), check 3012 ms, guard 3009 ms]", line, StringComparison.Ordinal);
    }

    [Fact]
    public void AFamilyWithNoRouteNote_IsDescribedAsBefore()
    {
        var timeline = NewTimeline();
        timeline.Register(ReadTimeline.FamilyStage, ["wait_stats_and_group_step"]);

        var line = timeline.DescribeOverBudget(TimeSpan.FromSeconds(3), null, 6, familyDeadlineFired: true, detectorDeadlineFired: false);
        Assert.Equal("family reads ran past 3000 ms (6 at a time): wait_stats_and_group_step not started", line);
    }

    [Fact]
    public async Task TheStepsBeforeTheFirstFamily_AreOnTheLine_EvenWhenOneThrows()
    {
        var timeline = NewTimeline();
        timeline.Register(ReadTimeline.FamilyStage, ["query_stats"]);
        await timeline.RecordAsync(ReadTimeline.PrefixStage, "scope reads", () => Task.CompletedTask);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            timeline.RecordAsync(ReadTimeline.PrefixStage, "coverage stamp", () => throw new InvalidOperationException("planted")));

        var prefix = timeline.Snapshot().Where(t => t.Stage == ReadTimeline.PrefixStage).ToArray();
        Assert.Equal(new[] { "scope reads", "coverage stamp" }, prefix.Select(t => t.Name).ToArray());
        Assert.All(prefix, t => Assert.NotNull(t.ElapsedMs));

        var line = timeline.DescribeOverBudget(TimeSpan.FromSeconds(3), null, 6, familyDeadlineFired: true, detectorDeadlineFired: false)!;
        Assert.StartsWith("before the families: scope reads started at ", line, StringComparison.Ordinal);
        Assert.Contains("coverage stamp started at ", line, StringComparison.Ordinal);
        Assert.Contains("; family reads ran past 3000 ms", line, StringComparison.Ordinal);
    }

    [Fact]
    public void AGuardTheServerTimedOut_IsToldFromOneThatFaulted()
    {
        var statementTimeout = new PostgresException("canceling statement due to statement timeout", "ERROR", "ERROR", PostgresErrorCodes.QueryCanceled);
        var commandTimeout = new NpgsqlException("Exception while reading from stream", new TimeoutException());
        var otherServerError = new PostgresException("relation does not exist", "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);

        Assert.Equal(ReadRoute.GuardTimedOut, PgFactCollector.GuardFailureReason(statementTimeout));
        Assert.Equal(ReadRoute.GuardTimedOut, PgFactCollector.GuardFailureReason(commandTimeout));
        Assert.Equal(ReadRoute.GuardFaulted, PgFactCollector.GuardFailureReason(otherServerError));
        Assert.Equal(ReadRoute.GuardFaulted, PgFactCollector.GuardFailureReason(new InvalidOperationException("planted")));
    }
}
