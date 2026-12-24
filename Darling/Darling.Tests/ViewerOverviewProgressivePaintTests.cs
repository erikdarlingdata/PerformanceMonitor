/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11847: the Overview draws each lane when its own reads return, not when the slowest of the ten does. The seam is
/// <see cref="OverviewProgressivePaint.PaintWhenDoneAsync"/> with no window and no store: one read is held open and another is
/// already done, so the order the lanes were drawn in is the order the reads returned in.
/// </summary>
public sealed class ViewerOverviewProgressivePaintTests
{
    [Fact]
    public async Task ALaneIsDrawnWhenItsReadReturns_WhileASlowerReadIsStillHeld()
    {
        var drawn = new List<string>();
        var heldWaits = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var waits = OverviewProgressivePaint.PaintWhenDoneAsync([heldWaits.Task], () => drawn.Add("waits"), null, default);
        var cpu = OverviewProgressivePaint.PaintWhenDoneAsync([Task.FromResult(1)], () => drawn.Add("cpu"), null, default);

        await cpu;
        Assert.Equal(["cpu"], drawn);
        Assert.False(waits.IsCompleted);

        heldWaits.SetResult(1);
        await waits;
        Assert.Equal(["cpu", "waits"], drawn);
    }
}
