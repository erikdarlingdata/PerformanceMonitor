/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11009: <c>server_config</c> ships hourly, and a row that sets a run time of day and no frequency still runs it once a day at that
/// time. The viewer agrees: its schedule editor accepts the time on a row left at the default, and its interval reads (the health
/// stamp and every other read of the schedule rows) show such a row as daily.
/// </summary>
public sealed class ServerConfigRunAtViewerTests
{
    private const string ServerConfig = "server_config";
    private const int ServerId = 7;

    private static CollectorScheduleEditItem Item(string runAt, int? frequency = null)
    {
        var item = CollectorSchedulePresets.BuildDefaultSchedule().Single(i => i.Name == ServerConfig);
        item.RunAtText = runAt;
        if (frequency is int f)
        {
            item.FrequencyMinutes = f;
        }

        return item;
    }

    [Fact]
    public void TheEditor_AcceptsARunTimeOnARowLeftAtTheDefaultFrequency_AndKeepsTodaysCheckForAnExplicitOne()
    {
        var shippedFrequency = CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes;
        Assert.Equal(shippedFrequency, Item("02:00").FrequencyMinutes);

        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { Item("02:00") }, out var error), error);

        /* An explicit hourly or 90 minute interval is not whole days, so the time is still refused. */
        Assert.False(CollectorScheduleOverlay.ValidateSchedule(new[] { Item("02:00", 30) }, out var refusal));
        Assert.NotEqual("", refusal);
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { Item("02:00", 1440) }, out error), error);
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { Item("02:00", 0) }, out error), error);
    }

    [Fact]
    public void TheEditorsLine_ForARowAtTheDefaultFrequency_IsTheDailyRunAndNotTheWholeDayRefusal()
    {
        var shipped = CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes;
        var line = CollectorScheduleRunAtText.Describe(
            ServerConfig, "02:00", shipped, ServerId, null, ServerClock.Utc, false, new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc));
        Assert.Contains("02:00", line, StringComparison.Ordinal);
        Assert.DoesNotContain(CollectorRunTime.IntervalRefusalMessage(ServerConfig, 60), line, StringComparison.Ordinal);

        var explicitHourly = CollectorScheduleRunAtText.Describe(
            ServerConfig, "02:00", 30, ServerId, null, ServerClock.Utc, false, new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc));
        Assert.Equal(CollectorRunTime.IntervalRefusalMessage(ServerConfig, 30), explicitHourly);
    }

    [Fact]
    public void ARunTimeTypedOnAServerRowAtTheDefault_IsSavedWithNoFrequency_SoTheServiceReadsItDaily()
    {
        var none = Array.Empty<CollectorScheduleRow>();
        var rows = CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("02:00") }, ServerId, none);
        Assert.Null(Assert.Single(rows).FrequencyMinutes);

        var explicitDaily = CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("02:00", 1440) }, ServerId, none);
        Assert.Equal(1440, Assert.Single(explicitDaily).FrequencyMinutes);
    }

    [Fact]
    public void AServerSave_UnderAFleetRunTime_DoesNotTurnTheInheritedTimeIntoHourlyWithARunTime()
    {
        /* #11009 round 3: the fleet holds 02:00 for server_config and sets no frequency. A Save of any unrelated edit on a server
           writes a row for every collector. An explicit 60 on this one would be hourly under the inherited time, which the service
           refuses by dropping the time. The row the Save writes must resolve as the grid shows it. */
        var shipped = CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes;
        var fleetRow = new CollectorScheduleRow(null, ServerConfig, null, 14, null, null, 120);
        var fleetRows = new[] { fleetRow };

        var inherited = Assert.Single(CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("Use default") }, ServerId, fleetRows));
        var daily = CollectorScheduleDefaults.ResolveFrequencyMinutes(ServerConfig, null, null, runAtSet: true);
        Assert.NotEqual(shipped, daily);
        Assert.Equal(daily, CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(ServerConfig, inherited, fleetRow));

        /* "None" on the server stops the fleet's time, so the same row is hourly. */
        var stopped = Assert.Single(CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("None") }, ServerId, fleetRows)) with { RunAtMinute = -1 };
        Assert.Equal(shipped, CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(ServerConfig, stopped, fleetRow));

        /* A fleet row that sets a frequency keeps a server's explicit one: held at 60 under a fleet 120 stays 60. */
        var fleetWithFrequency = new CollectorScheduleRow(null, ServerConfig, 120, null, null, null);
        var held = Assert.Single(CollectorScheduleOverlay.ToServerOverrideRows(
            new[] { Item("Use default", shipped) }, ServerId, new[] { fleetWithFrequency }));
        Assert.Equal(shipped, held.FrequencyMinutes);
    }

    [Fact]
    public void ARunTimeOnAServerHeldAtTheDefaultUnderAFleetFrequency_IsRefused_BecauseTheSaveWritesItHourly()
    {
        /* #11037: the fleet row sets 120 for server_config, so a server row the grid holds at 60 is written as an explicit 60,
           which with a run time is hourly and the service drops the time. The editor judges the run time on that 60. */
        var shipped = CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes;
        var fleetRows = new[] { new CollectorScheduleRow(null, ServerConfig, 120, null, null, null) };
        var item = Item("02:00", shipped);

        var written = Assert.Single(CollectorScheduleOverlay.ToServerOverrideRows(new[] { item }, ServerId, fleetRows));
        Assert.Equal(shipped, written.FrequencyMinutes);

        Assert.False(CollectorScheduleOverlay.ValidateSchedule(new[] { item }, ServerId, fleetRows, out var refusal));
        Assert.Equal(CollectorRunTime.IntervalRefusalMessage(ServerConfig, shipped), refusal);

        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        Assert.Equal(
            CollectorRunTime.IntervalRefusalMessage(ServerConfig, shipped),
            CollectorScheduleRunAtText.Describe(ServerConfig, "02:00", shipped, ServerId, null, ServerClock.Utc, false, now,
                scheduleRows: fleetRows));

        /* The same grid at the fleet scope has no fleet layer under it, and a server under a fleet row with no frequency
           writes none: both stay daily, as #11009 has them. */
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { item }, null, fleetRows, out var error), error);
        var noFleetFrequency = new[] { new CollectorScheduleRow(null, ServerConfig, null, 14, null, null) };
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { item }, ServerId, noFleetFrequency, out error), error);
        Assert.False(CollectorScheduleOverlay.FleetSetsFrequency(ServerConfig, null, fleetRows));

        /* A whole-day frequency on the server is still accepted under the fleet frequency. */
        Assert.True(CollectorScheduleOverlay.ValidateSchedule(new[] { Item("02:00", 1440) }, ServerId, fleetRows, out error), error);
    }

    [Fact]
    public void TheLine_ForAServerOnUseDefault_UnderAFleetRowWithAnExplicitHourlyFrequencyAndARunTime_IsTheWholeDayRefusal()
    {
        /* #11037: the fleet row holds an explicit 60 and 02:00 for server_config (the CLI can write it). A server on "Use default
           schedule" writes no row, so the service resolves it on the fleet's 60, which is hourly, and drops the time. The grid then
           shows the fleet's 60 and 02:00, and the line says what the service does. */
        var shipped = CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes;
        var fleetRow = new CollectorScheduleRow(null, ServerConfig, shipped, null, null, null, 120);
        var fleetRows = new[] { fleetRow };
        Assert.Equal(shipped, CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(ServerConfig, null, fleetRow));

        var now = new DateTime(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
        Assert.Equal(
            CollectorRunTime.IntervalRefusalMessage(ServerConfig, shipped),
            CollectorScheduleRunAtText.Describe(ServerConfig, "02:00", shipped, ServerId, 120, ServerClock.Utc, false, now,
                usesDefaultSchedule: true, scheduleRows: fleetRows));

        /* A fleet row with a run time and no frequency resolves daily, so the same server's line is the daily run (#11009). */
        var noFrequency = new[] { new CollectorScheduleRow(null, ServerConfig, null, null, null, null, 120) };
        Assert.Equal(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(ServerConfig, null, null, runAtSet: true),
            CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes(ServerConfig, null, noFrequency[0]));
        Assert.StartsWith(
            "Uses the fleet-wide run time (02:00).",
            CollectorScheduleRunAtText.Describe(ServerConfig, "02:00", shipped, ServerId, 120, ServerClock.Utc, false, now,
                usesDefaultSchedule: true, scheduleRows: noFrequency),
            StringComparison.Ordinal);
    }

    [Fact]
    public void AFleetSave_WithAFleetRunTimeAndACustomRetention_WritesNoFrequencyForTheDefaultCadence()
    {
        /* #11009 round 3: a custom retention makes the fleet row exist, and its frequency column must not carry the default 60,
           which would make the fleet's 02:00 hourly with a run time. NULL falls through to the shipped default, and a reload
           shows that default on the grid. */
        var item = Item("02:00");
        item.RetentionDays = 7;

        var row = Assert.Single(CollectorScheduleOverlay.ToFleetOverrideRows(new[] { item }));
        Assert.Null(row.FrequencyMinutes);
        Assert.Equal(7, row.RetentionDays);

        var reloaded = CollectorScheduleOverlay.BuildEffectiveSchedule(new[] { row }, null).Single(i => i.Name == ServerConfig);
        Assert.Equal(CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes, reloaded.FrequencyMinutes);
        Assert.Equal(7, reloaded.RetentionDays);
    }

    [Fact]
    public void TheHealthStamp_ShowsARunTimeOnlyRowAsDaily_AndAnExplicitFrequencyAsItIs()
    {
        var runTimeOnly = new[] { new CollectorRunTimeRow(ServerId, ServerConfig, 120) };

        var row = new CollectorHealthRow { CollectorName = ServerConfig };
        ViewerDataService.ApplyScheduledFrequencies(
            [row], ServerId, CollectorScheduleOverlay.WithRunTimes(Array.Empty<CollectorScheduleRow>(), runTimeOnly));
        Assert.Equal(1440, row.EffectiveFrequencyMinutes);

        /* No run time: the shipped hourly interval. */
        var plain = new CollectorHealthRow { CollectorName = ServerConfig };
        ViewerDataService.ApplyScheduledFrequencies(
            [plain], ServerId, CollectorScheduleOverlay.WithRunTimes(Array.Empty<CollectorScheduleRow>(), Array.Empty<CollectorRunTimeRow>()));
        Assert.Equal(60, plain.EffectiveFrequencyMinutes);

        /* A run time on another server does not apply. */
        var other = new CollectorHealthRow { CollectorName = ServerConfig };
        ViewerDataService.ApplyScheduledFrequencies(
            [other], 8, CollectorScheduleOverlay.WithRunTimes(Array.Empty<CollectorScheduleRow>(), runTimeOnly));
        Assert.Equal(60, other.EffectiveFrequencyMinutes);

        /* A row with a frequency of its own keeps it, run time or not. */
        var explicitRow = new CollectorHealthRow { CollectorName = ServerConfig };
        ViewerDataService.ApplyScheduledFrequencies(
            [explicitRow], ServerId,
            CollectorScheduleOverlay.WithRunTimes([new CollectorScheduleRow(ServerId, ServerConfig, 30, null, null)], runTimeOnly));
        Assert.Equal(30, explicitRow.EffectiveFrequencyMinutes);

        /* A fleet-wide run time with the server's own frequency unset is daily on every server. */
        var fleet = new CollectorHealthRow { CollectorName = ServerConfig };
        ViewerDataService.ApplyScheduledFrequencies(
            [fleet], ServerId,
            CollectorScheduleOverlay.WithRunTimes(Array.Empty<CollectorScheduleRow>(), [new CollectorRunTimeRow(null, ServerConfig, 120)]));
        Assert.Equal(1440, fleet.EffectiveFrequencyMinutes);

        /* A server row that sets no frequency, with a run time of the same server on it, is merged and not duplicated. */
        var merged = CollectorScheduleOverlay.WithRunTimes(
            [new CollectorScheduleRow(ServerId, "SERVER_CONFIG", null, null, null)], runTimeOnly);
        Assert.Equal(120, Assert.Single(merged).RunAtMinute);
    }

    [Fact]
    public void TheIntervalReadsOfTheOtherViewerSurfaces_SeeTheRunTimeThroughTheRows()
    {
        var rows = CollectorScheduleOverlay.WithRunTimes(
            Array.Empty<CollectorScheduleRow>(), [new CollectorRunTimeRow(ServerId, ServerConfig, 120)]);

        Assert.Equal(1440, CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(ServerConfig, ServerId, rows));
        Assert.Equal(60, CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(ServerConfig, ServerId + 1, rows));
    }
}
