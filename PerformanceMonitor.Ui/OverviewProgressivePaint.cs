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

namespace PerformanceMonitor.Ui;

/// <summary>
/// #11847: how the Overview paints its lanes. The ten lane reads start together and each lane is drawn when its own reads return, not
/// when the slowest of the ten does, so the CPU lane (a read of about 0.2 s) no longer waits for the total-waits lane (about 2.3 s).
/// A comparison ghost line waits for two things only: its own comparison read and the lane it is drawn on.
/// </summary>
public static class OverviewProgressivePaint
{
    /// <summary>
    /// Waits for <paramref name="reads"/> to settle, then runs <paramref name="paint"/> once, on the caller's context. A read that
    /// failed does not stop the paint: <paramref name="paint"/> reads each task's own state and draws the lane as failed, and
    /// <paramref name="onReadFailed"/> gets the first failure to log. When <paramref name="cancel"/> is cancelled by then, the pass
    /// has been superseded and nothing is drawn, so a late result never lands over the newer pass's chart.
    /// </summary>
    public static async Task PaintWhenDoneAsync(IReadOnlyCollection<Task> reads, Action paint, Action<Exception>? onReadFailed, CancellationToken cancel)
    {
        ArgumentNullException.ThrowIfNull(paint);
        ArgumentNullException.ThrowIfNull(reads);

        try
        {
            await Task.WhenAll(reads);
        }
        catch (Exception ex)
        {
            onReadFailed?.Invoke(ex);
        }

        if (cancel.IsCancellationRequested)
            return;

        paint();
    }
}
