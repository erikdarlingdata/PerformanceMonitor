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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12292: the top-procedures mid planner takes the mid on the io hourly where the hourly stitch names that one relation, which is the answer on a
/// store whose interval hourly never filled (the stitch stands the io hourly in for it). A stitch that names the legacy hourly or a second
/// relation, and an io hourly that starts after the mid, still read raw. Pure decision logic over a hand-built coverage, no database.
/// </summary>
public sealed class TopProceduresIoHourlyMidPlanTests
{
    private const string Legacy = TimescaleSupport.ProcedureStatsHourlyView;
    private const string Interval = TimescaleSupport.ProcedureStatsIntervalHourlyView;
    private const string Io = TimescaleSupport.ProcedureStatsIoHourlyView;

    private static readonly DateTime Start = new(2026, 12, 2, 12, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(24);
    private static readonly DateTime MidStart = new(2026, 12, 2, 13, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Ceiling = new(2026, 12, 3, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Floor = MidStart.AddDays(-2);

    private static RollupCoverage Coverage(Dictionary<string, DateTime> floors, Dictionary<string, DateTime> ceilings) =>
        new(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);

    private static Dictionary<string, DateTime> Views(params (string View, DateTime At)[] entries) =>
        entries.ToDictionary(e => e.View, e => e.At, StringComparer.Ordinal);

    private static string[] StitchOf(RollupCoverage coverage) =>
        coverage.StitchedArmsOf(Legacy, RollupCoverage.StitchTier.Hourly, MidStart).Select(a => a.Relation).ToArray();

    private static DarlingDataReader.HourlyMid? Plan(RollupCoverage coverage) =>
        DarlingDataReader.PlanProceduresHourlyMid(RollupAvailability.All, coverage, TopRanking.Cpu, Start, End);

    [Fact]
    public void TheIoHourlyMid_IsPlanned_WhereTheStitchNamesTheIoHourlyAlone_AndNotWhereItReadsTheLegacyHourlyOrStartsLate()
    {
        /* A store whose interval hourly never filled: the legacy and interval hourlies hold no row, the io hourly reaches back past the window. The
           stitch stands the io hourly in for the interval hourly, and the mid reads the io hourly. */
        var fresh = Coverage(Views((Io, Floor)), Views((Io, Ceiling)));
        Assert.Equal(Io, fresh.IoHourlyFor(Interval, MidStart));
        Assert.Equal(new[] { Io }, StitchOf(fresh));
        var mid = Plan(fresh);
        Assert.NotNull(mid);
        Assert.Equal(Io, mid!.View);
        Assert.Equal(MidStart, mid.MidStart);
        Assert.Equal(Ceiling, mid.MidEnd);

        /* The same io hourly beside a filled interval hourly: the stitch names the interval hourly alone, and the mid reads the relation the coverage names. */
        var settled = Coverage(Views((Interval, Floor), (Io, Floor)), Views((Interval, Ceiling), (Io, Ceiling)));
        Assert.Equal(new[] { Interval }, StitchOf(settled));
        var settledMid = Plan(settled);
        Assert.NotNull(settledMid);
        Assert.Equal(settled.IoHourlyFor(Interval, MidStart), settledMid!.View);

        /* Legacy rows that end below the io hourly's floor are not in the window: the stitch is the io hourly alone and the mid reads it. */
        var oldLegacy = Coverage(Views((Legacy, MidStart.AddDays(-30)), (Io, Floor)), Views((Io, Ceiling)));
        Assert.Equal(new[] { Io }, StitchOf(oldLegacy));
        Assert.Equal(Io, Plan(oldLegacy)?.View);

        /* A legacy hourly with rows below an interval hourly that starts inside the mid: the stitch splits and names the legacy hourly. The io hourly
           reaches the window and the mid has its hours, so the stitch is the only refusal. */
        var split = Coverage(Views((Legacy, MidStart.AddDays(-30)), (Interval, MidStart.AddHours(5)), (Io, Floor)), Views((Interval, Ceiling), (Io, Ceiling)));
        Assert.Contains(Legacy, StitchOf(split));
        Assert.True(StitchOf(split).Length > 1);
        Assert.True(split.FloorOf(split.IoHourlyFor(Interval, MidStart)) is DateTime splitFloor && splitFloor <= MidStart);
        Assert.Null(Plan(split));

        /* An io hourly that starts after the mid's first hour: the stitch is the io hourly alone and the floor refuses it. */
        var late = Coverage(Views((Io, MidStart.AddHours(3))), Views((Io, Ceiling)));
        Assert.Equal(new[] { Io }, StitchOf(late));
        Assert.Null(Plan(late));
    }
}
