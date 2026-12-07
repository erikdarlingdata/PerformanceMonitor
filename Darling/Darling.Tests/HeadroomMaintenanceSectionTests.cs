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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>#10527: the maintenance windows section of <c>get_headroom_projection</c> as built from a projection: at most
/// <see cref="DarlingMcpHeadroomMaintenance.JobsListed"/> jobs, nearest to missing their window first, the rest counted, and a server
/// with no tag answers empty.</summary>
public sealed class HeadroomMaintenanceSectionTests
{
    private static MaintenanceJobProjection Job(string name, MaintenanceProjectionStatus status, decimal? crossing) =>
        new(name, MaintenanceJobKind.Backup, new TimeOnly(6, 0), status, null, null, null, null, null, crossing, false, 0, 0, 0, 0, 0, name + " summary");

    private static JsonElement Serialize(object? node) => JsonDocument.Parse(JsonSerializer.Serialize(node)).RootElement;

    [Fact]
    public void MoreTaggedJobsThanListed_ListsTheNearestToMissingFirst_AndCountsTheRest()
    {
        var jobs = new List<MaintenanceJobProjection>
        {
            Job("fits", MaintenanceProjectionStatus.FitsUpTo, null),
            Job("weak", MaintenanceProjectionStatus.WeakFit, null),
            Job("crosses at 4", MaintenanceProjectionStatus.CrossesWindow, 4.00m),
            Job("too few", MaintenanceProjectionStatus.TooFewRuns, null),
            Job("past today", MaintenanceProjectionStatus.PastWindowToday, null),
            Job("crosses at 1.5", MaintenanceProjectionStatus.CrossesWindow, 1.50m),
            Job("not growing", MaintenanceProjectionStatus.NotGrowingWithSize, null),
        };
        var result = new MaintenanceWindowResult(new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc), 1m, true, jobs, ["an assumption"]);

        var section = DarlingMcpHeadroomMaintenance.Build(jobs.Count, result);

        Assert.Equal(DarlingMcpHeadroomMaintenance.StatusOk, section.Status);
        Assert.Null(section.Note);
        var node = Serialize(section.Maintenance);
        Assert.Equal(7, node.GetProperty("jobs_total").GetInt32());
        Assert.Equal(5, node.GetProperty("jobs_shown").GetInt32());
        Assert.Equal(
            new[] { "past today", "crosses at 1.5", "crosses at 4", "fits", "not growing" },
            node.GetProperty("jobs").EnumerateArray().Select(j => j.GetProperty("job_name").GetString() ?? "").ToArray());
        Assert.Equal("5 of 7 tagged jobs are listed, nearest to missing their window first. Not listed: 2 more. get_maintenance_jobs lists every tagged job.",
            node.GetProperty("jobs_note").GetString());
        Assert.True(node.GetProperty("untested").GetBoolean());
    }

    [Fact]
    public void FiveJobsWithTheLongestEscapedNamesAndEveryAssumption_ListFewer_InsideTheSectionsBytes()
    {
        /* 128 characters the reply escapes to 6 bytes each, a 400-character summary and every assumption sentence: five such jobs pass the
           section's share, so it lists fewer, nearest first, and says why. */
        var jobs = Enumerable.Range(1, 5)
            .Select(n => new MaintenanceJobProjection(n.ToString("00", System.Globalization.CultureInfo.InvariantCulture) + new string('ж', 126),
                MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), MaintenanceProjectionStatus.CrossesWindow, null, null, null, null, null,
                1m + n, false, 27, 0, 0, 0, 0, new string('s', 400)))
            .ToList();
        string[] assumptions =
        [
            MaintenanceWindowProjection.UntestedAssumption, MaintenanceWindowProjection.BackupsOutsideAgentAssumption,
            MaintenanceWindowProjection.ServerTotalSizeAssumption, MaintenanceWindowProjection.JobHistoryNotCollectedYetAssumption,
            MaintenanceWindowProjection.NoServerClockAssumption,
        ];
        var result = new MaintenanceWindowResult(new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc), 1m, true, jobs, assumptions);

        var section = DarlingMcpHeadroomMaintenance.Build(jobs.Count, result);

        var bytes = JsonSerializer.SerializeToUtf8Bytes(section.Maintenance, PerformanceMonitor.Common.McpHelpers.JsonOptions).Length;
        Assert.True(bytes <= DarlingMcpHeadroomMaintenance.SectionBytes, $"{bytes} bytes");
        var node = Serialize(section.Maintenance);
        int shown = node.GetProperty("jobs_shown").GetInt32();
        Assert.InRange(shown, 1, 4);
        Assert.Equal(5, node.GetProperty("jobs_total").GetInt32());
        Assert.Equal(jobs.Take(shown).Select(j => j.JobName), node.GetProperty("jobs").EnumerateArray().Select(j => j.GetProperty("job_name").GetString()!));
        Assert.Contains("and fewer here, because the section would pass 5,120 bytes of the reply", node.GetProperty("jobs_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void AServerWithNoTag_AnswersEmpty_WithNoSection_AndANote()
    {
        var result = new MaintenanceWindowResult(new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc), 1m, true, [], []);

        var section = DarlingMcpHeadroomMaintenance.Build(0, result);

        Assert.Equal(DarlingMcpHeadroomMaintenance.StatusEmpty, section.Status);
        Assert.Null(section.Maintenance);
        Assert.Contains("set_maintenance_job", section.Note, StringComparison.Ordinal);
    }
}
