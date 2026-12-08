/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11043: the purge keeps at least the baseline window for the collectors whose raw rows the anomaly baselines read, so every
/// surface that takes or shows a retention for one of them says so. A Keep of 7 on <c>file_io_stats</c> used to be stored and
/// accepted while the purge kept 30 days, which read as a setting in force. The refusal is the one check the editor, the command
/// line and the MCP tool share, so it is driven here directly. The editor load and the read-back line are driven pure.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CollectorRetentionFloorShownTests
{
    private const string Baseline = "file_io_stats";
    private const string Daily = "index_object_stats";
    private const int Lower = 7;

    [Fact]
    public void RetentionError_RefusesAShorterRetention_ForEveryCollectorTheBaselinesReadRaw_AndSaysWhy()
    {
        foreach (var collector in DarlingRetentionHorizons.BaselineServingRawCollectors)
        {
            var floor = BaselineMath.BaselineWindowDays;
            var refusal = CollectorScheduleBounds.RetentionError(collector, floor - 1);

            Assert.NotNull(refusal);
            Assert.Contains(collector, refusal, StringComparison.Ordinal);
            Assert.Contains(floor.ToString(CultureInfo.InvariantCulture), refusal, StringComparison.Ordinal);
            Assert.Contains("baseline", refusal, StringComparison.OrdinalIgnoreCase);
            Assert.Null(CollectorScheduleBounds.RetentionError(collector, floor));
            Assert.Null(CollectorScheduleBounds.RetentionError(collector, CollectorScheduleDefaults.MaxRetentionDays));
        }

        Assert.NotNull(CollectorScheduleBounds.RetentionError(Baseline, Lower));
        Assert.NotNull(CollectorScheduleBounds.RetentionError(Baseline, 0));
    }

    [Fact]
    public void RetentionError_StillAcceptsAShortRetention_ForACollectorOutsideTheSet()
    {
        Assert.DoesNotContain(Daily, DarlingRetentionHorizons.BaselineServingRawCollectors);
        Assert.Null(CollectorScheduleBounds.RetentionError(Daily, Lower));
        Assert.Null(CollectorScheduleBounds.RetentionError(Daily, 1));
        Assert.NotNull(CollectorScheduleBounds.RetentionError(Daily, 0));
        Assert.NotNull(CollectorScheduleBounds.RetentionError(Daily, CollectorScheduleDefaults.MaxRetentionDays + 1));
    }

    /// <summary>The reporter's case: a fleet row of 7 on <c>file_io_stats</c>. The window loads what the purge keeps, so it shows 30,
    /// an unrelated Save is not refused, and the Save writes the 30.</summary>
    [Fact]
    public void TheEditor_LoadsAStoredFleetRetentionUnderTheFloor_AsTheFloor_AndAnUnrelatedSaveIsNotRefused()
    {
        var stored = new[]
        {
            new CollectorScheduleRow(null, Baseline, null, Lower, null, null),
            new CollectorScheduleRow(null, Daily, null, Lower, null, null),
        };

        var grid = CollectorScheduleOverlay.BuildEffectiveSchedule(stored, null);

        Assert.Equal(BaselineMath.BaselineWindowDays, grid.Single(g => g.Name == Baseline).RetentionDays);
        Assert.Equal(Lower, grid.Single(g => g.Name == Daily).RetentionDays);
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(grid, out var error), error);

        var written = CollectorScheduleOverlay.ToFleetOverrideRows(grid);
        Assert.DoesNotContain(written, r => r.CollectorName == Baseline && r.RetentionDays != BaselineMath.BaselineWindowDays);
        Assert.Equal(Lower, written.Single(r => r.CollectorName == Daily).RetentionDays);
    }

    /// <summary>The same stored 7 on a server's own row is never read by the purge, so it loads as the floor too and does not refuse
    /// the server's Save.</summary>
    [Fact]
    public void TheEditor_LoadsAServerRowUnderTheFloor_AsTheFloor()
    {
        const int serverId = 5;
        var stored = new[] { new CollectorScheduleRow(serverId, Baseline, null, Lower, null, null) };

        var grid = CollectorScheduleOverlay.BuildEffectiveSchedule(stored, serverId);

        Assert.Equal(BaselineMath.BaselineWindowDays, grid.Single(g => g.Name == Baseline).RetentionDays);
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(grid, out var error), error);
    }

    /// <summary>The command-line read-back: a fleet row under the floor names the days the purge keeps. A server row, which the purge
    /// never reads, and a collector outside the set say nothing extra.</summary>
    [Fact]
    public void TheCliReadBack_NamesTheDaysThePurgeKeeps_ForAFleetRowUnderTheFloor_Only()
    {
        var floorText = BaselineMath.BaselineWindowDays.ToString(CultureInfo.InvariantCulture);

        var fleet = DarlingCliCommands.FormatCollectorScheduleRows(Baseline, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(null, Baseline, null, Lower, true, null, null),
        });
        var server = DarlingCliCommands.FormatCollectorScheduleRows(Baseline, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(9, Baseline, null, Lower, true, null, "a-server"),
        });
        var outside = DarlingCliCommands.FormatCollectorScheduleRows(Daily, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(null, Daily, null, Lower, true, null, null),
        });

        Assert.Contains(fleet, l => l.Contains("retention=7 days", StringComparison.Ordinal) && l.Contains(floorText + " days", StringComparison.Ordinal));
        Assert.DoesNotContain(server, l => l.Contains("purge keeps", StringComparison.Ordinal));
        Assert.DoesNotContain(outside, l => l.Contains("purge keeps", StringComparison.Ordinal));
    }
}
