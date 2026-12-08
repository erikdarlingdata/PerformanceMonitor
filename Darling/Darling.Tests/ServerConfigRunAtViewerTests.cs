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
        var rows = CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("02:00") }, ServerId);
        Assert.Null(Assert.Single(rows).FrequencyMinutes);

        var withoutTime = CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("Use default") }, ServerId);
        Assert.Equal(CollectorScheduleDefaults.All[ServerConfig].FrequencyMinutes, Assert.Single(withoutTime).FrequencyMinutes);

        var explicitDaily = CollectorScheduleOverlay.ToServerOverrideRows(new[] { Item("02:00", 1440) }, ServerId);
        Assert.Equal(1440, Assert.Single(explicitDaily).FrequencyMinutes);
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
