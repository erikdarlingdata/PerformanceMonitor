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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12875: the rows of the Viewer's Patroni grids.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresPatroniTests
{
    [Fact]
    public void MembersListTheLeaderFirstAndSayUnknownLag()
    {
        var rows = PgDisplay.PatroniMembers(
        [
            new("a", "replica", "start failed", null, null, null, null),
            new("b", "replica", "streaming", 4, 12582912, null, null),
            new("c", "leader", "running", 4, null, null, null),
            new("d", "replica", "in archive recovery", 4, null, null, null),
        ]);

        Assert.Equal(["c", "a", "b", "d"], rows.Select(r => r.Member));
        Assert.Equal("\u2014", rows[0].Lag);
        Assert.Equal("unknown", rows[1].Lag);
        Assert.Equal(PgDisplay.Bytes(12582912), rows[2].Lag);
        Assert.Equal([false, true, false, false], rows.Select(r => r.IsUnhealthy));
    }

    [Fact]
    public void PromotionsShowTheDisplayZoneAndADashForWhatIsMissing()
    {
        var at = new DateTime(2026, 11, 17, 19, 26, 57, DateTimeKind.Utc);
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        var savedClock = ViewerTimeHelper.ActiveServerClock;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            ViewerTimeHelper.ActiveServerClock = ServerClock.FixedOffset(570);

            var rows = PgDisplay.PatroniPromotions([new(3, 1, null, at, "pg1"), new(2, 1, null, null, "")]);

            Assert.Equal("2026-11-18 04:56:57", rows[0].Time);
            Assert.Equal(("\u2014", "\u2014"), (rows[1].Time, rows[1].NewLeader));
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            ViewerTimeHelper.ActiveServerClock = savedClock;
        }
    }

    [Fact]
    public void TheNoteSaysPausedStaleAndTheLastError()
    {
        var now = DateTime.UtcNow;
        var old = new DarlingPgPatroniReader.PgPatroniSnapshot(now.AddMinutes(-6), "s", "4", true, []);

        var note = PgDisplay.PatroniNote(old, new("ERROR", "address 1: HTTP 503."), now);

        Assert.StartsWith("Failover is paused. Last read ", note);
        Assert.EndsWith("more than 5 minutes ago. address 1: HTTP 503.", note);
        Assert.Equal("", PgDisplay.PatroniNote(old with { CollectionTimeUtc = now, Paused = false }, new("SUCCESS", null), now));
    }
}
