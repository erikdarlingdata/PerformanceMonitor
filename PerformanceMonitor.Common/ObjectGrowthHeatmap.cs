/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>One database's object growth: the ranked objects, their daily sizes, and the two snapshots the growth compares.</summary>
/// <param name="GrowthFrom">The snapshot the growth is measured from, UTC. Null when the window holds one snapshot only, so there is no growth.</param>
/// <param name="GrowthTo">The database's newest snapshot, UTC. Null when the window holds none.</param>
public sealed record ObjectGrowthHeatmap<TObject>(
    List<TObject> Objects, List<FinOpsObjectDaySample> Samples, DateTime? GrowthFrom, DateTime? GrowthTo)
{
    public void Deconstruct(out List<TObject> objects, out List<FinOpsObjectDaySample> samples) => (objects, samples) = (Objects, Samples);
}

/// <summary>The words above the object growth grid, the same in the Viewer and Lite.</summary>
public static class ObjectGrowthText
{
    /// <summary>The most objects the desktop reads list.</summary>
    public const int TopObjects = 20;

    /// <summary>"Top 20 objects by growth" when the read filled its cap, so the database can hold more, else "19 objects". Empty for none.</summary>
    public static string Count(int shown, int cap = TopObjects) =>
        shown == 0 ? "" : shown >= cap ? $"Top {CountText.Plural(shown, "object")} by growth" : CountText.Plural(shown, "object");

    /// <summary>Which snapshots the growth compares, with the times in the caller's display. Empty when there is no growth to explain.</summary>
    public static string Span(DateTime? growthFromUtc, DateTime? growthToUtc, Func<DateTime, string> display)
    {
        ArgumentNullException.ThrowIfNull(display);
        return growthFromUtc is { } from && growthToUtc is { } to ? $"Growth is measured from {display(from)} to {display(to)}." : "";
    }
}
