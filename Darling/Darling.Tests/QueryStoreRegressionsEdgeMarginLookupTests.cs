/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11358: the as-of read's edge-margin lookup runs before the plan, and its trust test is relative to its start. It must start at the lowest
/// start the plan can choose, or a young store whose health captures begin inside the day before the baseline would trust a measured margin that
/// the lookup after the plan did not.
/// </summary>
public sealed class QueryStoreRegressionsEdgeMarginLookupTests
{
    private static readonly DateTime Midnight = new(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);

    private static QueryStoreRegressionBaseline.ArmSpans Spans(DateTime regular, DateTime failure, DateTime? baselineDay) =>
        new(regular, QueryStoreIntervalWide.WideStartBound.TablePurgeEdge, failure, QueryStoreIntervalWide.WideStartBound.Window, true, null) { BaselineDay = baselineDay };

    [Fact]
    public void TheLookup_StartsAtTheBaselineDay_WhenThePlanCanMoveTheRegularStartDownToIt()
    {
        var regular = Midnight.AddHours(2);
        Assert.Equal(Midnight, DarlingQueryStoreRegressionReader.EdgeMarginLookupStart(Spans(regular, regular.AddHours(3), Midnight)));
    }

    [Fact]
    public void TheLookup_StartsAtTheLowerArmStart_WhenThereIsNoBaselineDay()
    {
        var regular = Midnight.AddHours(2);
        Assert.Equal(regular, DarlingQueryStoreRegressionReader.EdgeMarginLookupStart(Spans(regular, regular.AddHours(3), null)));
        Assert.Equal(regular.AddHours(-1), DarlingQueryStoreRegressionReader.EdgeMarginLookupStart(Spans(regular, regular.AddHours(-1), null)));
    }

    [Fact]
    public void TheLookup_KeepsALowerFailureStart_BelowTheBaselineDay()
    {
        var failure = Midnight.AddDays(-1);
        Assert.Equal(failure, DarlingQueryStoreRegressionReader.EdgeMarginLookupStart(Spans(Midnight.AddHours(2), failure, Midnight)));
    }
}
