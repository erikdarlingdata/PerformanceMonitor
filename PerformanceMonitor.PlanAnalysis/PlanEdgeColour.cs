/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// One of the seven colors of a plan edge, keyed by how far the child operator's actual rows diverged
/// from its estimate. <see cref="Neutral"/> is the default, the other six are over/underestimate tiers.
/// </summary>
public enum PlanEdgeColourKey
{
    /// <summary>Estimated plan, or actual within the neutral band: the plain default edge color.</summary>
    Neutral,

    /// <summary>Underestimated (more actual rows than estimated), first tier past the limit.</summary>
    LightOrange,

    /// <summary>Underestimated, second tier (limit x 10).</summary>
    FluoOrange,

    /// <summary>Underestimated, third tier (limit x 100).</summary>
    FluoRed,

    /// <summary>Overestimated (fewer actual rows than estimated), first tier past the limit.</summary>
    Blue,

    /// <summary>Overestimated, second tier (limit x 10).</summary>
    LightBlue,

    /// <summary>Overestimated, third tier (limit x 100).</summary>
    FluoBlue,
}

/// <summary>
/// Plan-edge color by the actual-vs-expected row ratio of the CHILD operator (actual plans only).
/// "Expected" is <see cref="RowEstimateHelper.GetExpectedRows"/>: the per-execution estimate times
/// ActualExecutions on the inner side of a Nested Loops join, the plain estimate elsewhere, because a
/// parallel zone's ActualExecutions only counts threads (#4627). Tier limits are PerformanceStudio's
/// (<c>GetLinkColorBrush</c>, PerformanceStudio#594 / #597). No WPF dependency, so tests can pin each tier.
/// </summary>
public static class PlanEdgeColour
{
    /// <summary>The floor PerformanceStudio clamps the divergence-limit setting to.</summary>
    public const double MinDivergenceLimit = 2.0;

    /// <summary>PerformanceStudio's default divergence-limit setting (before clamping).</summary>
    public const double DefaultDivergenceLimit = 10.0;

    /// <summary>
    /// The color key for the edge feeding <paramref name="child"/>, with expected rows from
    /// <see cref="RowEstimateHelper.GetExpectedRows"/> so no caller passes the wrong basis (#4627).
    /// <paramref name="divergenceLimit"/> is the raw setting, clamped to <see cref="MinDivergenceLimit"/>.
    /// </summary>
    public static PlanEdgeColourKey ForChild(PlanNode child, double divergenceLimit)
        => ForChild(child.HasActualStats, child.ActualRows, RowEstimateHelper.GetExpectedRows(child), divergenceLimit);

    /// <summary>
    /// The tier logic on plain numbers. <paramref name="divergenceLimit"/> is the raw setting, clamped here
    /// to <see cref="MinDivergenceLimit"/>. <paramref name="actualRows"/> and <paramref name="expectedRows"/>
    /// are both totals across every execution. A bare per-execution estimate for a node that ran more than
    /// once is the #4627 bug, so viewer code uses <see cref="ForChild(PlanNode, double)"/>.
    /// </summary>
    public static PlanEdgeColourKey ForChild(bool hasActualStats, double actualRows, double expectedRows, double divergenceLimit)
    {
        if (!hasActualStats)
            return PlanEdgeColourKey.Neutral;

        divergenceLimit = System.Math.Max(MinDivergenceLimit, divergenceLimit);

        var accuracyRatio = RowEstimateHelper.GetRowAccuracyRatio(actualRows, expectedRows);

        // Within the neutral band — keep the default color.
        if (accuracyRatio >= 1.0 / divergenceLimit && accuracyRatio <= divergenceLimit)
            return PlanEdgeColourKey.Neutral;

        // Underestimated bands (accuracyRatio > 1 means more actual rows than estimated).
        if (accuracyRatio > divergenceLimit)
        {
            if (accuracyRatio >= divergenceLimit * 100)
                return PlanEdgeColourKey.FluoRed;
            if (accuracyRatio >= divergenceLimit * 10)
                return PlanEdgeColourKey.FluoOrange;
            return PlanEdgeColourKey.LightOrange;
        }

        // Overestimated bands (accuracyRatio < 1 means fewer actual rows than estimated).
        if (accuracyRatio < 1.0 / (divergenceLimit * 100))
            return PlanEdgeColourKey.FluoBlue;
        if (accuracyRatio < 1.0 / (divergenceLimit * 10))
            return PlanEdgeColourKey.LightBlue;
        return PlanEdgeColourKey.Blue;
    }
}
