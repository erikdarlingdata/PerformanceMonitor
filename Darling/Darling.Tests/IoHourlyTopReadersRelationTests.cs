/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10226: the relation the ranked top queries and top procedures reads name for the splice, the ceiling and the first-bucket probe
/// (<see cref="DarlingDataReader.TopQueriesHourlyRelation"/>, <see cref="DarlingDataReader.TopProceduresHourlyRelation"/>): the io hourly on the io route, the
/// io hourly where the interval hourly alone serves the window and the io hourly reaches as far back into it, the legacy hourly otherwise. Pure decision
/// logic, no database. Kept apart from <see cref="IoHourlySuccessorReadersTests"/> because it names the reader's own helpers.
/// </summary>
public sealed class IoHourlyTopReadersRelationTests
{
    private static readonly DateTime Now = new(2026, 12, 2, 12, 0, 0, DateTimeKind.Unspecified);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    private static RollupCoverage Coverage(
        string legacy, string interval, string io, double? legacyFloorDays, double? intervalFloorDays, double? ioFloorDays,
        DateTime? intervalCeiling = null, DateTime? ioCeiling = null)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (legacyFloorDays is double l)
        {
            floors[legacy] = DaysAgo(l);
        }

        if (intervalFloorDays is double i)
        {
            floors[interval] = DaysAgo(i);
        }

        if (ioFloorDays is double o)
        {
            floors[io] = DaysAgo(o);
        }

        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (intervalCeiling is DateTime ic)
        {
            ceilings[interval] = ic;
        }

        if (ioCeiling is DateTime oc)
        {
            ceilings[io] = oc;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    private static RollupCoverage QueryCoverage(double? legacyFloorDays, double? intervalFloorDays, double? ioFloorDays, DateTime? intervalCeiling = null, DateTime? ioCeiling = null) =>
        Coverage(
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            legacyFloorDays, intervalFloorDays, ioFloorDays, intervalCeiling, ioCeiling);

    private static RollupCoverage ProcedureCoverage(double? legacyFloorDays, double? intervalFloorDays, double? ioFloorDays) =>
        Coverage(
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
            legacyFloorDays, intervalFloorDays, ioFloorDays);

    [Fact]
    public void TopQueriesHourlyRelation_IsTheIoHourlyOnTheIoRoute_AndTheServedRelationOtherwise()
    {
        var covering = QueryCoverage(null, 30, 30);
        var late = QueryCoverage(null, 30, 3);

        /* The io route names the io hourly whatever the coverage says: the route table decided it. */
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(RollupCoverage.Unknown, io: true, DaysAgo(5)));

        /* Any other read names the io hourly where the interval hourly alone serves and the io hourly reaches the window, and the legacy hourly where not. */
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(covering, io: false, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(covering, io: false, DaysAgo(40)));
        /* #10226: a window that starts before the io floor reads the io hourly stitched to the frozen interval hourly below that floor. */
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(late, io: false, DaysAgo(5)));
        Assert.Contains("collect." + TimescaleSupport.QueryStatsIntervalHourlyView, late.StitchedRelationSql(DarlingDataReader.TopQueriesHourlyRelation(late, io: false, DaysAgo(5)), "f", DaysAgo(5), RollupCoverage.StitchTier.Hourly), StringComparison.Ordinal);
        Assert.Equal(TimescaleSupport.QueryStatsHourlyView, DarlingDataReader.TopQueriesHourlyRelation(RollupCoverage.Unknown, io: false, DaysAgo(5)));

        /* The relation the read names is the one the ceiling, the splice and the first-bucket probe are asked about. The io hourly's ceiling is an hour past the interval hourly's. */
        var withCeilings = QueryCoverage(null, 30, 30, intervalCeiling: Now.AddHours(-3), ioCeiling: Now.AddHours(-2));
        var relation = DarlingDataReader.TopQueriesHourlyRelation(withCeilings, io: false, DaysAgo(40));
        Assert.Equal(Now.AddHours(-2), withCeilings.HourlyEndCeiling(relation, DaysAgo(40)));
        /* #10226: the window starts below the io floor, so the FROM item is the io hourly stitched to the interval hourly below that floor. */
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, relation);
        var stitched = withCeilings.StitchedRelationSql(relation, "f", DaysAgo(40), RollupCoverage.StitchTier.Hourly);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", stitched, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", stitched, StringComparison.Ordinal);
    }

    [Fact]
    public void TopQueriesHourlyRelation_IsTheLegacyHourly_WhenTheIoHourlysCeilingIsAnHourBehindTheIntervalHourlys()
    {
        /* The io hourly refreshes after the interval hourly, so for a while its ceiling is an hour short: the read ends where the interval route's read ends, on the interval hourly. */
        var behind = QueryCoverage(null, 30, 30, intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-2));
        var sameHour = QueryCoverage(null, 30, 30, intervalCeiling: Now.AddMinutes(-20), ioCeiling: Now.AddMinutes(-50));

        Assert.Equal(TimescaleSupport.QueryStatsHourlyView, DarlingDataReader.TopQueriesHourlyRelation(behind, io: false, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.QueryStatsHourlyView, DarlingDataReader.TopQueriesHourlyRelation(behind, io: false, DaysAgo(40)));
        Assert.Equal(Now.AddHours(-1), behind.HourlyEndCeiling(DarlingDataReader.TopQueriesHourlyRelation(behind, io: false, DaysAgo(5)), DaysAgo(5)));
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(sameHour, io: false, DaysAgo(5)));

        /* The io route's own relation is the route table's decision and does not move. */
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DarlingDataReader.TopQueriesHourlyRelation(behind, io: true, DaysAgo(5)));
    }

    [Fact]
    public void TopProceduresHourlyRelation_IsTheLegacyHourly_WhenTheIoHourlysCeilingIsAnHourBehindTheIntervalHourlys()
    {
        var behind = Coverage(
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
            null, 30, 30, intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-2));
        var sameHour = Coverage(
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
            null, 30, 30, intervalCeiling: Now.AddMinutes(-20), ioCeiling: Now.AddMinutes(-50));

        Assert.Equal(TimescaleSupport.ProcedureStatsHourlyView, DarlingDataReader.TopProceduresHourlyRelation(behind, io: false, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.ProcedureStatsHourlyView, DarlingDataReader.TopProceduresHourlyRelation(behind, io: false, DaysAgo(40)));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(sameHour, io: false, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(behind, io: true, DaysAgo(5)));
    }

    [Fact]
    public void TopProceduresHourlyRelation_IsTheIoHourlyOnTheIoRoute_AndTheServedRelationOtherwise()
    {
        var covering = ProcedureCoverage(null, 30, 30);
        var late = ProcedureCoverage(null, 30, 3);

        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(RollupCoverage.Unknown, io: true, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(covering, io: false, DaysAgo(5)));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(covering, io: false, DaysAgo(40)));
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, DarlingDataReader.TopProceduresHourlyRelation(late, io: false, DaysAgo(5)));
        Assert.Contains("collect." + TimescaleSupport.ProcedureStatsIntervalHourlyView, late.StitchedRelationSql(DarlingDataReader.TopProceduresHourlyRelation(late, io: false, DaysAgo(5)), "f", DaysAgo(5), RollupCoverage.StitchTier.Hourly), StringComparison.Ordinal);
        Assert.Equal(TimescaleSupport.ProcedureStatsHourlyView, DarlingDataReader.TopProceduresHourlyRelation(RollupCoverage.Unknown, io: false, DaysAgo(5)));
    }
}
