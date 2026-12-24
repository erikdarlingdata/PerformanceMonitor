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
/// #11847: how the Overview paints its lanes. The lane reads start together and each lane is drawn when its own reads
/// return, not when the slowest does. A comparison ghost line waits only for its own comparison read and its lane.
/// </summary>
public static class OverviewProgressivePaint
{
    /// <summary>
    /// Waits for <paramref name="reads"/> to settle, then runs <paramref name="paint"/> once on the caller's context.
    /// A failed read does not stop the paint: <paramref name="paint"/> reads each task's state and draws the lane as
    /// failed, and <paramref name="onReadFailed"/> gets the first failure. When <paramref name="cancel"/> is cancelled by
    /// then, the pass is superseded and nothing is drawn.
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
