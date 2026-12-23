/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: the rows of the Resource Semaphore grids and the Query Store Regressions empty sentence.</summary>
public sealed class QueryStoreRegressionAndSemaphoreGridTests
{
    [Fact]
    public void ResourceSemaphoreRows_ShowNoInstantForAZeroPeak_AndNoDeltaForAnUnknownInterval()
    {
        var at = new DateTime(2026, 3, 4, 5, 6, 7);
        var pressure = new ResourceSemaphorePressureGridRow(new MemoryGrantWindowRow
        {
            ResourceSemaphoreId = 1, PoolId = 2, PeakWaiterCount = 0, PeakWaitersAt = at, PeakGrantedMemoryMb = 0, PeakGrantedAt = at,
        });
        Assert.Null(pressure.PeakWaitersAtLocal);
        Assert.Null(pressure.PeakGrantedAtLocal);
        Assert.Equal("Small query", pressure.SemaphoreName);
        Assert.Equal("Default pool", pressure.PoolName);

        var snapshot = new ResourceSemaphoreSnapshotGridRow(new ResourceSemaphoreRow
        {
            ResourceSemaphoreId = 0, TimeoutErrorCountDelta = 0, ForcedGrantCountDelta = 0, SampleIntervalSeconds = 0,
        });
        Assert.Equal("Regular", snapshot.SemaphoreName);
        Assert.Null(snapshot.TimeoutErrorCountDelta);
        Assert.Null(snapshot.ForcedGrantCountDelta);
    }

    [Fact]
    public void RegressionsNote_SaysTheCapAShortBaselineAndTheDroppedDatabases()
    {
        Assert.Equal("", ServerTab.RegressionsNote(3, 3, null, null));
        Assert.Equal("Showing the top 50 of 1,200, ranked by total added duration.", ServerTab.RegressionsNote(50, 1200, null, []));
        Assert.Equal(
            "The baseline starts at 2026-03-04 05:06: older data is not stored. Dropped databases left out: OldOne, OldTwo.",
            ServerTab.RegressionsNote(3, 3, "2026-03-04 05:06", ["OldOne", "OldTwo"]));
    }

    [Fact]
    public void RegressionsEmptyText_TellsNoBaselineFromNothingRegressed()
    {
        Assert.Equal("No Query Store data before the selected range to compare with.", ServerTab.RegressionsEmptyText(false, true));
        Assert.Equal("No Query Store data in the selected time range.", ServerTab.RegressionsEmptyText(true, false));
        Assert.Equal("No query regressed against the 7 days before.", ServerTab.RegressionsEmptyText(true, true));
    }
}
