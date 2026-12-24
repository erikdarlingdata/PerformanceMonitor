/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3525: the daily classifier bands deadlocks as a rate over <see cref="DailyHealthSignals.Window"/>, so each
/// calendar row has to hand it the hours its counts cover. Without a window a storming day stops at Warning, and a
/// whole-day window on a day still forming dilutes a storm against hours that have not happened.
/// </summary>
public sealed class DailyCalendarRowWindowTests
{
    [Fact]
    public void ADayStillForming_IsRatedOverItsElapsedHours_WithItsRunsAndPeakBlock()
    {
        var day = new DateTime(2026, 9, 1);
        var service = new DarlingHealthReader.DailySummaryReadRow(
            day, 0m, "", 0, 1, 0, 0, 0, 0, 0, 0, MaxBlockDurationMs: 60_000, HasData: true)
        {
            ReferenceUtc = day.AddHours(1),
            CollectionRuns = 12,
        };
        var viewer = new DailySummaryRow
        {
            SummaryDate = day,
            ReferenceUtc = day.AddHours(1),
            CollectionRuns = 12,
            MaxBlockDurationMs = 60_000,
        };

        foreach (var signals in new[] { service.ToSignals(), viewer.ToSignals() })
        {
            Assert.Equal(TimeSpan.FromHours(1), signals.Window);
            Assert.Equal(12, signals.CollectionRuns);
            Assert.Equal(60_000, signals.PeakBlockWaitMs);
        }
    }
}
