/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4966: the viewer's five Configuration grids show the newest snapshot, so each ends with a <c>Collected</c> column that says when
/// that snapshot was captured, the same last column Lite's twin grids carry. The column shows the time to the second in the display
/// zone and sorts by the stored UTC instant.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerConfigGridCollectedColumnTests
{
    [Fact]
    public void CaptureTimeLocal_WordsTheUtcInstant_InTheDisplayZone_ToTheSecond()
    {
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        var savedClock = ViewerTimeHelper.ActiveServerClock;
        var savedCulture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            ViewerTimeHelper.ActiveServerClock = ServerClock.Resolve("Eastern Standard Time", -300);
            var at = new DateTime(2026, 1, 15, 17, 4, 59, DateTimeKind.Unspecified);

            Assert.Equal("2026-01-15 12:04:59", new ServerConfigRow { CaptureTime = at }.CaptureTimeLocal);
            Assert.Equal("2026-01-15 12:04:59", new DatabaseConfigRow { CaptureTime = at }.CaptureTimeLocal);
            Assert.Equal("2026-01-15 12:04:59", new DatabaseScopedConfigRow { CaptureTime = at }.CaptureTimeLocal);
            Assert.Equal("2026-01-15 12:04:59", new QueryStoreHealthRow { CaptureTime = at }.CaptureTimeLocal);
            Assert.Equal("2026-01-15 12:04:59", new TraceFlagRow { CaptureTime = at }.CaptureTimeLocal);

            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            Assert.Equal("2026-01-15 17:04:59", new TraceFlagRow { CaptureTime = at }.CaptureTimeLocal);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            ViewerTimeHelper.ActiveServerClock = savedClock;
            CultureInfo.CurrentCulture = savedCulture;
        }
    }
}
