/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>The CPU Scheduler, Latch, Spinlock and Running Jobs grids end in a "Collected" column that says when their snapshot
/// was collected (#4966): the display-zone time to the second, sorted on the stored DateTime, as the viewer's other Collected columns.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerSnapshotCollectedColumnTests
{
    [Fact]
    public void TheDisplayText_IsTheDisplayZonesWallTime_ToTheSecond()
    {
        var saved = CultureInfo.CurrentCulture;
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            var at = new DateTime(2026, 10, 3, 14, 5, 9, DateTimeKind.Unspecified);
            // A literal, so the format string itself is pinned.
            var expected = "2026-10-03 14:05:09";
            Assert.Equal(expected, HistoryTime.CollectionLocal(at));
            Assert.Equal(expected, new RunningJobRow { CollectionTime = at }.CollectionTimeLocal);
            Assert.Equal(expected, new LatchStatsSnapshotRow("L", 0, 0, 0, null, null, null, at).CollectionTimeLocal);
            Assert.Equal(expected, new SpinlockStatsSnapshotRow("S", 0, 0, 0, 0, 0, null, null, null, at).CollectionTimeLocal);
            Assert.Equal(expected, new CpuSchedulerGridRow { CollectionTime = at }.CollectionTimeLocal);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            CultureInfo.CurrentCulture = saved;
        }
    }
}
