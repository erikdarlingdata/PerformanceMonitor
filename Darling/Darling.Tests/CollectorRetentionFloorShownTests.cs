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
using System.Threading.Tasks;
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
    /// an unrelated Save is not refused, and a Save that writes the row carries the 30.</summary>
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

        /* file_io_stats ships at 30 days, so a grid at the floor writes no row for it (the table stays sparse). A second edit on the row,
           its frequency, makes the Save write one, so the retention it carries is checked, and Single fails when no row is written. */
        grid.Single(g => g.Name == Baseline).FrequencyMinutes = 2;
        var written = CollectorScheduleOverlay.ToFleetOverrideRows(grid);
        Assert.Equal(BaselineMath.BaselineWindowDays, written.Single(r => r.CollectorName == Baseline).RetentionDays);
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

    /// <summary>A fleet row stored above the ten-year cap (the store's cap constraint is NOT VALID, so one from before it can exist) is
    /// what the purge lowers, so the read-back gives the cap as the reason for a collector outside the baseline set, not the baselines.
    /// A baseline collector stored under its floor still gets the baseline reason.</summary>
    [Fact]
    public void TheCliReadBack_GivesTheCapAsTheReason_ForAFleetRowAboveTheCap_AndTheBaselinesOnlyForARowUnderTheFloor()
    {
        const int aboveCap = 5000;
        var capText = CollectorScheduleDefaults.MaxRetentionDays.ToString(CultureInfo.InvariantCulture);

        var outside = DarlingCliCommands.FormatCollectorScheduleRows(Daily, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(null, Daily, null, aboveCap, true, null, null),
        });
        var baseline = DarlingCliCommands.FormatCollectorScheduleRows(Baseline, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(null, Baseline, null, Lower, true, null, null),
        });

        var line = Assert.Single(outside, l => l.Contains("retention=5000 days", StringComparison.Ordinal));
        Assert.Contains("the purge keeps " + capText + " days", line, StringComparison.Ordinal);
        Assert.DoesNotContain("anomaly baselines", line, StringComparison.Ordinal);
        Assert.Contains(baseline, l => l.Contains("anomaly baselines", StringComparison.Ordinal));
    }

    /// <summary>The editor loads a stored fleet retention above the cap as the cap, so ValidateSchedule, which refuses a value over the
    /// cap, does not refuse every unrelated Save.</summary>
    [Fact]
    public void TheEditor_LoadsAStoredFleetRetentionAboveTheCap_AsTheCap_AndAnUnrelatedSaveIsNotRefused()
    {
        var stored = new[] { new CollectorScheduleRow(null, Daily, null, 5000, null, null) };

        var grid = CollectorScheduleOverlay.BuildEffectiveSchedule(stored, null);

        Assert.Equal(CollectorScheduleDefaults.MaxRetentionDays, grid.Single(g => g.Name == Daily).RetentionDays);
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(grid, out var error), error);
    }

    private static readonly string[] GatedRawCollectors ={ "query_stats", "procedure_stats", "query_store" };

    /// <summary>A store with no raw hypertable has nothing the gated raw purge owns, so a collector's raw rows keep the schedule's days
    /// and the tool and the read-back add no raw figure.</summary>
    [Fact]
    public void RawKeptDays_IsNull_ForEveryCollector_OnAPlainStore()
    {
        var plain = new HashSet<string>();

        foreach (var collector in GatedRawCollectors.Append(Baseline).Append(Daily))
        {
            Assert.Null(DarlingRetention.RawKeptDays(collector, plain));
        }
    }

    /// <summary>On a TimescaleDB store the three raw relations are the gated raw purge's, so the collectors that write them keep raw rows
    /// for the raw span whatever the schedule says. A collector whose table is not a raw relation says nothing.</summary>
    [Fact]
    public void RawKeptDays_IsTheRawSpan_ForTheThreeGatedRawCollectors_OnATimescaleStore()
    {
        var timescale = new HashSet<string>(TimescaleSupport.RawRelations, StringComparer.Ordinal);
        var rawDays = (int)TimescaleSupport.RawRetentionSpan.TotalDays;

        foreach (var collector in GatedRawCollectors)
        {
            Assert.True(DarlingRetention.TargetsRawRelation(collector));
            Assert.Equal(rawDays, DarlingRetention.RawKeptDays(collector, timescale));
        }

        foreach (var collector in new[] { Baseline, Daily })
        {
            Assert.False(DarlingRetention.TargetsRawRelation(collector));
            Assert.Null(DarlingRetention.RawKeptDays(collector, timescale));
        }
    }

    /// <summary>The read-back names the raw days beside a fleet row's retention on a TimescaleDB store, and not on a plain store, on a
    /// server row (the purge never reads it) or for a collector whose raw table is not gated.</summary>
    [Fact]
    public void TheCliReadBack_NamesTheRawDays_OnATimescaleStore_ForAFleetRowOfAGatedRawCollector_Only()
    {
        var timescale = new HashSet<string>(TimescaleSupport.RawRelations, StringComparer.Ordinal);
        var rawText = ((int)TimescaleSupport.RawRetentionSpan.TotalDays).ToString(CultureInfo.InvariantCulture) + " days";
        var fleetRow = new DarlingCliCommands.CollectorScheduleReadbackRow(null, "query_stats", null, 90, true, null, null);

        var onTimescale = DarlingCliCommands.FormatCollectorScheduleRows("query_stats", new[] { fleetRow }, null, timescale);
        var onPlain = DarlingCliCommands.FormatCollectorScheduleRows("query_stats", new[] { fleetRow }, null, new HashSet<string>());
        var server = DarlingCliCommands.FormatCollectorScheduleRows("query_stats", new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(9, "query_stats", null, 90, true, null, "a-server"),
        }, null, timescale);
        var outside = DarlingCliCommands.FormatCollectorScheduleRows(Daily, new[]
        {
            new DarlingCliCommands.CollectorScheduleReadbackRow(null, Daily, null, 90, true, null, null),
        }, null, timescale);

        Assert.Contains(onTimescale, l => l.Contains("retention=90 days", StringComparison.Ordinal) && l.Contains("raw rows: " + rawText, StringComparison.Ordinal));
        Assert.DoesNotContain(onPlain, l => l.Contains("raw rows", StringComparison.Ordinal));
        Assert.DoesNotContain(server, l => l.Contains("raw rows", StringComparison.Ordinal));
        Assert.DoesNotContain(outside, l => l.Contains("raw rows", StringComparison.Ordinal));
    }

    /// <summary>A catalog read that fails gives no raw figure and a note, never the figure a TimescaleDB store would get. The probe runs
    /// against a store nothing listens at, so the failure is the real one, and the sweep's own probe still answers all three relations
    /// for it (it keeps rows). A confirmed TimescaleDB set gives the raw span.</summary>
    [Fact]
    public async Task AFailedCatalogRead_ShowsNoRawFigureAndSaysSo_WhileAConfirmedTimescaleSetShowsTheRawSpan()
    {
        await using var unreachable = Npgsql.NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Database=x;Timeout=2;Pooling=false");
        var fleetRow = new DarlingCliCommands.CollectorScheduleReadbackRow(null, "query_stats", null, 90, true, null, null);

        var (relations, unreadable) = await DarlingRetention.ReadGatedRawForDisplayAsync(unreachable, TestContext.Current.CancellationToken);
        var lines = DarlingCliCommands.FormatCollectorScheduleRows("query_stats", new[] { fleetRow }, null, relations, unreadable);
        var sweepView = await DarlingRetention.ProbeGatedRawRelationsAsync(unreachable, null, TestContext.Current.CancellationToken);

        Assert.True(unreadable);
        Assert.Null(DarlingRetention.RawKeptDays("query_stats", relations));
        Assert.DoesNotContain(lines, l => l.Contains(" days on this TimescaleDB store", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.Contains(DarlingRetention.GatedRawUnreadableNote, StringComparison.Ordinal));
        Assert.Equal(TimescaleSupport.RawRelations.Count, sweepView.Count);

        var confirmed = new HashSet<string>(TimescaleSupport.RawRelations, StringComparer.Ordinal);
        var rawDays = (int)TimescaleSupport.RawRetentionSpan.TotalDays;
        var confirmedLines = DarlingCliCommands.FormatCollectorScheduleRows("query_stats", new[] { fleetRow }, null, confirmed, false);

        Assert.Equal(rawDays, DarlingRetention.RawKeptDays("query_stats", confirmed));
        Assert.Contains(confirmedLines, l => l.Contains("raw rows: " + rawDays.ToString(CultureInfo.InvariantCulture) + " days", StringComparison.Ordinal));
        Assert.DoesNotContain(confirmedLines, l => l.Contains(DarlingRetention.GatedRawUnreadableNote, StringComparison.Ordinal));
    }

    /// <summary>A queued command with a target server cannot store a retention the purge never reads: it takes the refusal the MCP tool and
    /// the CLI verb give. A fleet-wide retention, a clear on a server and a per-server frequency still plan a write.</summary>
    [Fact]
    public void AQueuedRetention_ForOneServer_IsRefused_WithTheSharedText_ButEveryOtherShapeStillPlans()
    {
        const string Args = "{\"collector_name\":\"index_object_stats\",\"retention_days\":14}";

        var targeted = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", 7, Args, "test"));
        var inArgs = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", null,
            "{\"collector_name\":\"index_object_stats\",\"retention_days\":14,\"server_id\":7}", "test"));
        var fleet = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", null, Args, "test"));
        var clearOnServer = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", 7,
            "{\"collector_name\":\"index_object_stats\",\"retention_days\":\"default\"}", "test"));
        var frequencyOnServer = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_frequency", 7,
            "{\"collector_name\":\"index_object_stats\",\"frequency_minutes\":1440}", "test"));

        Assert.Equal(CommandKind.Fail, targeted.Kind);
        Assert.Equal(DarlingCliCommands.PerServerRetentionRefusalText, targeted.FailReason);
        Assert.Equal(CommandKind.Fail, inArgs.Kind);
        Assert.Equal(DarlingCliCommands.PerServerRetentionRefusalText, inArgs.FailReason);
        Assert.Equal(CommandKind.StoreWrite, fleet.Kind);
        Assert.Equal(CommandKind.StoreWrite, clearOnServer.Kind);
        Assert.Equal(CommandKind.StoreWrite, frequencyOnServer.Kind);
    }

    /// <summary>A retention of 7 for one server on a collector with a baseline floor gets the per-server refusal, not the floor error: no
    /// per-server retention is ever used, so the floor would send the caller to a value that is refused anyway.</summary>
    [Fact]
    public void AQueuedRetentionUnderTheFloor_ForOneServer_GetsThePerServerRefusal_AndForTheFleetTheFloorError()
    {
        var args = "{\"collector_name\":\"" + Baseline + "\",\"retention_days\":" + Lower.ToString(CultureInfo.InvariantCulture) + "}";

        var oneServer = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", 7, args, "test"));
        var fleet = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(0, "set_collector_retention", null, args, "test"));

        Assert.Equal(CommandKind.Fail, oneServer.Kind);
        Assert.Equal(DarlingCliCommands.PerServerRetentionRefusalText, oneServer.FailReason);
        Assert.Equal(CommandKind.Fail, fleet.Kind);
        Assert.Equal(CollectorScheduleBounds.RetentionError(Baseline, Lower), fleet.FailReason);
    }
}
