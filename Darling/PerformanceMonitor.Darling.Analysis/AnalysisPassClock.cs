/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #10446: the one clock an on-demand <c>analyze_server</c> call counts its stage instants from, so server resolution,
/// the store route and the response fit come out of the same 4.75 s as the stages. A pass given no clock starts its own.
/// </summary>
public sealed class AnalysisPassClock
{
    private readonly long _startedAt;

    private AnalysisPassClock(long startedAt) => _startedAt = startedAt;

    /// <summary>A clock that starts now.</summary>
    public static AnalysisPassClock Start() => new(Stopwatch.GetTimestamp());

    /// <summary>The <see cref="Stopwatch.GetTimestamp"/> value the clock started at (#11356).</summary>
    public long StartTimestamp => _startedAt;

    /// <summary>The time since the clock started.</summary>
    public TimeSpan Elapsed => Stopwatch.GetElapsedTime(_startedAt);

    /// <summary>
    /// Arms <paramref name="source"/> to fire at <paramref name="instant"/> from the start of the clock, and now when that
    /// instant has passed. Null leaves it unfired: no budget.
    /// </summary>
    public void Arm(CancellationTokenSource source, TimeSpan? instant)
    {
        ArgumentNullException.ThrowIfNull(source);
        if (instant is not { } at)
            return;
        var left = at - Elapsed;
        if (left <= TimeSpan.Zero)
            source.Cancel();
        else
            source.CancelAfter(left);
    }
}
