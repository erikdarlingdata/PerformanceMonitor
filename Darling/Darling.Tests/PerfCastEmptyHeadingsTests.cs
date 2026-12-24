/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: with no projection the tab shows no heading over an empty list or grid.</summary>
public sealed class PerfCastEmptyHeadingsTests
{
    [Fact]
    public void WithNoProjection_NoHeadingStandsOverNothing()
    {
        var shown = StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(null);
            return new[] { "AssumptionsPanel", "LimitsHeading", "LimitsDataGrid", "PlanRiskHeading", "PlanRiskDataGrid" }
                .Select(name => ((UIElement)tab.FindName(name)).Visibility)
                .ToArray();
        });

        Assert.All(shown, visibility => Assert.Equal(Visibility.Collapsed, visibility));
    }
}
