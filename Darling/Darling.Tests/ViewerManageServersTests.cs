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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the Manage Servers grid's new "Last Collected" column projection (<see cref="ManagedServerListItem"/>):
/// the SERVICE's newest collection time (the MAX(collection_time) freshness signal the sidebar dots reuse) is
/// rendered in the viewer's timestamp-display mode, and a server the service has not collected yet reads
/// "Never" rather than a bogus epoch. The read itself (<see cref="ViewerDataService.GetServerFreshnessAsync"/>)
/// is a single documented query already exercised by the sidebar; the CELL logic is what this change adds, and
/// it is pure (given the display mode), so it is unit-testable without a live Postgres.
/// </summary>
/* Serialized: these classes flip the process-wide ViewerTimeHelper.CurrentDisplayMode static (each
   restores in finally, but xUnit runs CLASSES in parallel — two flippers racing corrupts the mode a
   third class reads). One shared collection serializes them. */
[Collection("viewer-time-statics")]
public sealed class ViewerManageServersColumnTests
{
    private static ManagedServerListItem Item(DateTime? lastCollectedUtc) =>
        new(new MonitoredServerRow { ServerId = 1, Host = "SQL2022", Name = "SQL2022" }, isFavorite: false)
        {
            LastCollectedUtc = lastCollectedUtc,
        };

    /// <summary>#7343: the Added column renders on the row's own clock, like Last Collected. A row whose clock is UTC+05:30 reads 20:00 in Server mode, 14:30 in UTC mode and this machine's wall time in Local mode, none of them labelled.</summary>
    [Theory]
    [InlineData(TimeDisplayMode.ServerTime)]
    [InlineData(TimeDisplayMode.UTC)]
    [InlineData(TimeDisplayMode.LocalTime)]
    public void CreatedDisplay_FollowsTheDisplayMode_OnTheRowsOwnClock(TimeDisplayMode mode)
    {
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
            var created = new DateTime(2026, 7, 1, 14, 30, 0, DateTimeKind.Utc);
            var item = new ManagedServerListItem(new MonitoredServerRow { ServerId = 1, Host = "SQL2022", Name = "SQL2022", CreatedAt = created }, isFavorite: false)
            {
                Clock = ServerClock.FixedOffset(330),
            };

            var expected = mode switch
            {
                TimeDisplayMode.ServerTime => "2026-07-01 20:00",
                TimeDisplayMode.UTC => "2026-07-01 14:30",
                _ => TimeZoneInfo.ConvertTimeFromUtc(created, TimeZoneInfo.Local).ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture),
            };
            Assert.Equal(expected, item.CreatedDisplay);
            Assert.Equal(created, item.CreatedAtUtc);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
        }
    }

    [Fact]
    public void LastCollectedDisplay_ReadsNever_WhenTheServiceHasNotCollectedYet()
    {
        Assert.Equal("Never", Item(lastCollectedUtc: null).LastCollectedDisplay);
    }

    /// <summary>#13516: a failed read is said, and a time that was read still shows when only the registry read failed.</summary>
    [Fact]
    public void LastCollected_SaysItCouldNotBeRead_WhenAReadFailed()
    {
        var now = new DateTime(2026, 7, 1, 15, 0, 0, DateTimeKind.Utc);
        MonitoredServerRow[] rows = [new() { ServerId = 1, Host = "a", Name = "a" }, new() { ServerId = 2, Host = "b", Name = "b" }];
        var times = new Dictionary<int, DateTime> { [1] = new(2026, 7, 1, 14, 30, 0, DateTimeKind.Unspecified) };
        string[] Cells(Dictionary<int, DateTime>? freshness, Dictionary<int, DarlingServer>? registered) =>
            ManageServersWindow.BuildItems(rows, freshness, registered, new Dictionary<int, ServerClock>(), _ => false, now).Select(i => i.LastCollectedDisplay).ToArray();

        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            Assert.Equal(["Could not be read", "Could not be read"], Cells(null, new()));
            Assert.Equal(["2026-07-01 14:30", "Could not be read"], Cells(times, null));
            Assert.Equal(["2026-07-01 14:30", "Never"], Cells(times, new()));
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
        }
    }

    [Fact]
    public void LastCollectedDisplay_FormatsTheNewestCollectionTime_InTheDisplayMode()
    {
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            // UTC mode is the identity conversion, so the naive-UTC collection time renders verbatim.
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            var lastCollected = new DateTime(2026, 7, 1, 14, 30, 0, DateTimeKind.Unspecified);

            Assert.Equal("2026-07-01 14:30", Item(lastCollected).LastCollectedDisplay);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
        }
    }
}
