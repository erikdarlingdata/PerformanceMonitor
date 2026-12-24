/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>#13010: the Viewer reads with no data-start probe of their own tell their caller where raw starts when raw answers a range it holds only part of.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test works inside its own ScratchPostgres database. */
[Collection("gap-cache-serial")]
[Trait("Cost", "Slow")]
public sealed class ViewerQueryStoreRawStartLiveTests
{
    [Fact]
    public async Task HistoryAndComparison_NameRawsStart_OnlyWhereRawHoldsPartOfTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        await ExecAsync(rig, BrokenRead, null, ct);
        async Task<(DateTime? History, DateTime? Comparison)> StartsAsync(DateTime start)
        {
            (DateTime? history, DateTime? comparison) = (null, null);
            await viewer.GetQueryStoreHistoryAsync(ServerId, "qsA", 3, start, S.AddHours(30), at => history = at, ct);
            await viewer.GetQueryStoreComparisonAsync(ServerId, S.AddDays(5), S.AddDays(5).AddHours(6), start, S.AddHours(30), null, at => comparison = at, ct);
            return (history, comparison);
        }

        /* The seed's oldest interval is 45 days back, so raw reaches the range's start. */
        Assert.Equal((null, null), await StartsAsync(S));

        await DropDaySFromRawAsync(rig, ct);
        var rawStart = S.AddHours(25).AddMinutes(10);
        Assert.Equal((rawStart, rawStart), await StartsAsync(S));
    }
}
