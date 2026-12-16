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

namespace Lite.Tests;

/// <summary>
/// #11847: the Overview draws each lane when its own reads return, not when the slowest of the ten does. The seam is
/// <see cref="OverviewProgressivePaint.PaintWhenDoneAsync"/> with no window and no store: one read is held open and another is
/// already done, so the order the lanes were drawn in is the order the reads returned in.
/// </summary>
public sealed class OverviewProgressivePaintTests
{
    [Fact]
    public async Task ALaneIsDrawnWhenItsReadReturns_WhileASlowerReadIsStillHeld()
    {
        var drawn = new List<string>();
        var heldWaits = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var waits = OverviewProgressivePaint.PaintWhenDoneAsync(default, () => drawn.Add("waits"), null, heldWaits.Task);
        var cpu = OverviewProgressivePaint.PaintWhenDoneAsync(default, () => drawn.Add("cpu"), null, Task.FromResult(1));

        await cpu;
        Assert.Equal(["cpu"], drawn);
        Assert.False(waits.IsCompleted);

        heldWaits.SetResult(1);
        await waits;
        Assert.Equal(["cpu", "waits"], drawn);
    }

    [Fact]
    public async Task APassSupersededBeforeItsReadReturns_DrawsNothing()
    {
        var drawn = new List<string>();
        using var cancel = new CancellationTokenSource();
        var held = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var lane = OverviewProgressivePaint.PaintWhenDoneAsync(cancel.Token, () => drawn.Add("late"), null, held.Task);
        cancel.Cancel();
        held.SetResult(1);
        await lane;

        Assert.Empty(drawn);
    }

    [Fact]
    public async Task AFailedRead_StillDrawsTheLane_AndReportsTheFailure()
    {
        var drawn = new List<string>();
        Exception? reported = null;

        await OverviewProgressivePaint.PaintWhenDoneAsync(default, () => drawn.Add("failed lane"), ex => reported = ex,
            Task.FromException(new TimeoutException("the read missed its deadline")), Task.FromResult(1));

        Assert.Equal(["failed lane"], drawn);
        Assert.Equal("the read missed its deadline", reported?.Message);
    }

    [Fact]
    public async Task AGhostLineWaitsForItsLane_AndItsComparisonRead()
    {
        var drawn = new List<string>();
        var heldLaneRead = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var heldRefRead = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);

        var lane = OverviewProgressivePaint.PaintWhenDoneAsync(default, () => drawn.Add("lane"), null, heldLaneRead.Task);
        var ghost = OverviewProgressivePaint.PaintWhenDoneAsync(default, () => drawn.Add("ghost"), null, lane, heldRefRead.Task);

        heldRefRead.SetResult(1);
        await Task.Yield();
        Assert.False(ghost.IsCompleted);
        Assert.Empty(drawn);

        heldLaneRead.SetResult(1);
        await ghost;
        Assert.Equal(["lane", "ghost"], drawn);
    }
}
