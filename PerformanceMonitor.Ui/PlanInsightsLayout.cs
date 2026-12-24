/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>
/// Whether the plan viewer's Plan Insights panel opens expanded. Its cards take up to 220 px, so in a viewer under
/// <see cref="ExpandedFromHeight"/> px an expanded panel leaves the plan graph under half the height. Below that height
/// the panel starts collapsed. At or above it starts expanded.
/// </summary>
public static class PlanInsightsLayout
{
    /// <summary>The viewer height, in px, from which the insights panel starts expanded.</summary>
    public const double ExpandedFromHeight = 640;

    /// <summary>True when a viewer <paramref name="viewerHeight"/> px tall opens the insights panel expanded.</summary>
    public static bool StartsExpanded(double viewerHeight) => viewerHeight >= ExpandedFromHeight;
}
