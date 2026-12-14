/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10226: which relation the hourly-raw-edges route reads its whole-hour middle from, and that the count guard's verdict names the relation it
/// proved. The middle reads the io hourly where it holds as much of the window as the interval hourly and is as current, and the interval hourly
/// everywhere else. The compiler takes the route only when the verdict's relation is the candidate's, so a count proven over one relation never
/// licenses a read of the other. Pure decision logic, no database.
/// </summary>
public sealed class IoHourlyEdgesRoutingTests
{
    private static readonly DateTime Now = new(2026, 7, 23, 12, 0, 0, DateTimeKind.Unspecified);
    private const double Day = 86_400d;

    private const string QueryCell =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\","
        + "\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\",\"unit\":\"count\"},"
        + "\"filters\":[{\"dimension\":\"query_hash\",\"op\":\"eq\",\"value\":\"0x1A2B3C4D5E6F7081\"}]}";

    private const string ProcedureCell =
        "{\"source\":\"procedure_stats\",\"measure\":\"proc_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\","
        + "\"overlay\":{\"measure\":\"proc_executions\",\"aggregate\":\"sum\",\"unit\":\"count\"},"
        + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"eq\",\"value\":\"usp_report\"}]}";

    private static readonly RollupAvailability NoIo = RollupAvailability.All with { QueryGrainIoHourly = false, ProcedureGrainIoHourly = false };

    public static TheoryData<string, string, string> Pairs => new()
    {
        { QueryCell, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView },
        { ProcedureCell, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView },
    };

    private static PanelPlan Plan(string cell)
    {
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(cell)!, []);
        Assert.True(error is null, error);
        return plan!;
    }

    /// <summary>The coverage a store reports. The io hourly's sample-count child holds rows from <paramref name="ioChildFloor"/>, or from the io hourly's own floor when none is
    /// given (a warm child), and holds none when <paramref name="noIoChild"/> is set (an absent, empty or unmeasured child).</summary>
    private static RollupCoverage Coverage(
        string interval, string io, DateTime? intervalFloor, DateTime? ioFloor, DateTime? intervalCeiling, DateTime? ioCeiling, RollupAvailability? availability = null,
        DateTime? ioChildFloor = null, bool noIoChild = false)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (!noIoChild && (ioChildFloor ?? ioFloor) is { } childFloor)
        {
            childFloors[IoHourlySampleCounts.ChildOf(io)!] = childFloor;
        }

        if (intervalFloor is { } a)
        {
            floors[interval] = a;
        }

        if (ioFloor is { } b)
        {
            floors[io] = b;
        }

        if (intervalCeiling is { } c)
        {
            ceilings[interval] = c;
        }

        if (ioCeiling is { } d)
        {
            ceilings[io] = d;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability ?? RollupAvailability.All, ceilings) { IoChildFloors = childFloors };
    }

    private static (ComposeHourlyEdgesCandidate? Candidate, string? Refusal) Decide(PanelPlan plan, RollupCoverage coverage, RollupAvailability? availability = null)
    {
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(
            plan, Now, Now.AddSeconds(-Day), Now, availability ?? RollupAvailability.All, coverage, fleetScope: true, out var refusal);
        return (candidate, refusal);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleReadsTheIoHourly_WhenItReachesAsFarBackAndIsAsCurrent(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var (candidate, refusal) = Decide(Plan(cell), coverage);

        Assert.Null(refusal);
        Assert.Equal(io, candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleReadsTheIoHourly_WhenItReachesTheFirstWholeHourAndTheIntervalHourlyDoesNot(string cell, string interval, string io)
    {
        /* The interval hourly starts an hour ago, after the window's first whole hour, so it alone would refuse the route. */
        var coverage = Coverage(interval, io, Now.AddHours(-1), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var (candidate, refusal) = Decide(Plan(cell), coverage);

        Assert.Null(refusal);
        Assert.Equal(io, candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleReadsTheIoHourly_WhenItsCeilingIsInTheSameHourAsTheIntervalHourlys(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-50));

        Assert.Equal(io, Decide(Plan(cell), coverage).Candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheIoHourlyStartsAfterTheFirstWholeHour(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddHours(-1), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var (candidate, refusal) = Decide(Plan(cell), coverage);

        Assert.Null(refusal);
        Assert.Equal(interval, candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheIoHourlysCeilingIsAnEarlierHour(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddHours(-3));

        Assert.Equal(interval, Decide(Plan(cell), coverage).Candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheIoHourlysCeilingIsNotMeasured(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), null);

        Assert.Equal(interval, Decide(Plan(cell), coverage).Candidate!.SuccessorView);
    }

    /* The window is the last day, so its first whole hour is Now minus a day: a child starting after it does not cover the middle. */
    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheIoChildStartsAfterTheMiddle(string cell, string interval, string io)
    {
        /* Every other gate passes: the io hourly reaches back three days and is as current as the interval hourly, but its child holds the last twelve hours only. */
        var cold = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20), ioChildFloor: Now.AddHours(-12));
        var warm = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20), ioChildFloor: Now.AddDays(-1));

        var (candidate, refusal) = Decide(Plan(cell), cold);

        Assert.Null(refusal);
        Assert.Equal(interval, candidate!.SuccessorView);
        Assert.Equal(io, Decide(Plan(cell), warm).Candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheIoChildHasNoMeasuredFloor(string cell, string interval, string io)
    {
        var noChild = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20), noIoChild: true);

        Assert.Equal(interval, Decide(Plan(cell), noChild).Candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheMiddleStaysOnTheIntervalHourly_WhenTheStoreHasNoIoHourly(string cell, string interval, string io)
    {
        var withFloors = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20), NoIo);
        var withoutFloors = Coverage(interval, io, Now.AddDays(-3), null, Now.AddMinutes(-20), null);

        Assert.Equal(interval, Decide(Plan(cell), withFloors, NoIo).Candidate!.SuccessorView);
        Assert.Equal(interval, Decide(Plan(cell), withoutFloors).Candidate!.SuccessorView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheRouteIsRefused_WhenNeitherRelationReachesTheFirstWholeHour(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddHours(-1), Now.AddHours(-1), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var (candidate, refusal) = Decide(Plan(cell), coverage);

        Assert.Null(candidate);
        Assert.Equal("hourly_edges_rollup_floor", refusal);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheRouteIsRefused_WhenTheMiddleWouldEndAtTheFrozenIntervalHourlysCeiling_BehindTheIoHourly(string cell, string interval, string io)
    {
        /* The interval hourly is frozen six hours ago and the io hourly starts twelve hours ago, after the middle's first whole hour, so the
           middle would stay on the interval hourly and end at the freeze, and the raw edge would read the six hours after it. */
        var frozen = Coverage(interval, io, Now.AddDays(-3), Now.AddHours(-12), Now.AddHours(-6), Now.AddMinutes(-20));
        var live = Coverage(interval, io, Now.AddDays(-3), Now.AddHours(-12), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var (candidate, refusal) = Decide(Plan(cell), frozen);

        Assert.Null(candidate);
        Assert.Equal("hourly_edges_frozen_middle", refusal);
        Assert.Equal(interval, Decide(Plan(cell), live).Candidate!.SuccessorView);
    }

    /* ─────────────────────────── the verdict names the relation it proved ─────────────────────────── */

    private static ComposeCompiled Compile(PanelPlan plan, RollupCoverage coverage, Func<ComposeHourlyEdgesCandidate, ComposeHourlyEdgesVerdict> verdictFor)
    {
        var start = Now.AddSeconds(-Day);
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan, Now, start, Now, RollupAvailability.All, coverage, fleetScope: true, out _);
        Assert.NotNull(candidate);
        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(null, start, Now, ComposeRunContext.NoVariables, RollupAvailability.All, Now, coverage, HourlyEdges: verdictFor(candidate!)));
        Assert.True(error is null, error);
        return compiled!;
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void AVerdictForTheIoHourly_TakesTheRoute_ReadingTheIoHourly(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var compiled = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null, io));

        Assert.Equal(ComposeSourceTier.HourlyRawEdges, compiled.Route.Tier);
        Assert.Contains($"collect.{io} ", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain($"collect.{interval} ", compiled.Sql, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void AVerdictForTheIntervalHourly_DoesNotLicenseAReadOfTheIoHourly(string cell, string interval, string io)
    {
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddDays(-3), Now.AddMinutes(-20), Now.AddMinutes(-20));

        /* The unnamed relation is the interval hourly, which is what a verdict built before the relation was carried means. */
        var unnamed = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null));
        var named = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null, interval));

        Assert.Equal(ComposeSourceTier.Raw, unnamed.Route.Tier);
        Assert.Equal(ComposeSourceTier.Raw, named.Route.Tier);
        Assert.DoesNotContain($"collect.{io} ", unnamed.Sql, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void AVerdictForTheIoHourly_DoesNotLicenseAReadOfTheIntervalHourly(string cell, string interval, string io)
    {
        /* The io hourly starts after the first whole hour, so the candidate names the interval hourly. */
        var coverage = Coverage(interval, io, Now.AddDays(-3), Now.AddHours(-1), Now.AddMinutes(-20), Now.AddMinutes(-20));

        var proven = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null, io));
        var matching = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null, interval));
        var unnamed = Compile(Plan(cell), coverage, c => new ComposeHourlyEdgesVerdict(c.SourceTable, c.HourStartUtc, c.HourEndUtc, null));

        Assert.Equal(ComposeSourceTier.Raw, proven.Route.Tier);
        Assert.Equal(ComposeSourceTier.HourlyRawEdges, matching.Route.Tier);
        Assert.Equal(ComposeSourceTier.HourlyRawEdges, unnamed.Route.Tier);
        Assert.Contains($"collect.{interval} ", matching.Sql, StringComparison.Ordinal);
    }
}
