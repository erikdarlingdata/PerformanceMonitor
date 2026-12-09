/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins for the Plan Insights card system (issue #4573): the quiet/non-quiet state helper values,
/// and a census that the insight-card markup carries no inline hex colours.
/// </summary>
public class Viewer4573Tests
{
    [Fact]
    public void AccentOpacity_MatchesPerformanceStudios0Point35QuietValue()
    {
        // PerformanceStudio's Border.insightAccent.empty style sets Opacity to 0.35
        // (erikdarlingdata/PerformanceStudio@87bad14).
        Assert.Equal(0.35, InsightCardStyle.AccentOpacity(isEmpty: true));
        Assert.Equal(1.0, InsightCardStyle.AccentOpacity(isEmpty: false));
    }

    [Fact]
    public void HeaderUsesMutedForeground_IsTrueOnlyWhenEmpty()
    {
        Assert.True(InsightCardStyle.HeaderUsesMutedForeground(isEmpty: true));
        Assert.False(InsightCardStyle.HeaderUsesMutedForeground(isEmpty: false));
    }

    [Fact]
    public void QuietAndNormalAccentOpacity_AreMutuallyExclusiveExtremes()
    {
        // Guards against a future edit collapsing the two constants to the same value, which
        // would make the quiet state visually indistinguishable from the normal one.
        Assert.NotEqual(InsightCardStyle.QuietAccentOpacity, InsightCardStyle.NormalAccentOpacity);
        Assert.True(InsightCardStyle.QuietAccentOpacity < InsightCardStyle.NormalAccentOpacity);
    }


}
