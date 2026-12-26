/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13319: a selected row is painted in the accent color, on which the status colors cannot be read. In every grid of the pages below each
/// text of a selected row is readable on its cell, and a row that is not selected keeps its status colors.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerSelectedRowContrastTests
{
    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void EveryTextOfASelectedRow_IsReadable_AndAnUnselectedRowKeepsItsStatusColors(string theme)
    {
        var reading = StaTestThread.Run(() => WithTheme(theme, () => SelectedRowProbe.Read(
            new FinOpsTab(),
            new ViewerServerTab(
                new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
                new DarlingServer(1, "selected-row", "selected-row", true, null)),
            new AvailabilityGroupsTab(),
            new StoreHostPanel(),
            new StoreHealthTab(),
            new PerfCastTab(),
            new AlertsHistoryTab(),
            new JobHistoryTab(),
            new FleetSweepsTab())));

        Assert.True(reading.UnreadableOnSelection.Count == 0, $"{theme}: {reading.UnreadableOnSelection.Count} texts{Environment.NewLine}"
            + string.Join(Environment.NewLine, reading.UnreadableOnSelection));
        foreach (var (column, color) in new[]
                 {
                     ("StatusDisplay", "#FFF39C12"), ("ProvisioningDisplay", "#FFE74C3C"), ("ImpactScore", "#FF27AE60"), ("HealthDisplay", "#FFE74C3C"),
                     ("LicenseWarning", "#FFE74C3C"), ("StatusBadge", "#FFFF6B6B"), ("DurationDeltaDisplay", "#FFFF6B6B"), ("CpuDeltaDisplay", "#FF4EC9B0"),
                 })
        {
            /* Other grids have a column of the same name with no status color. */
            var drawn = reading.Unselected
                .Where(t => t.Column == column && (t.Where.StartsWith("FinOpsTab.", StringComparison.Ordinal) || t.Where.EndsWith("ComparisonGrid", StringComparison.Ordinal)))
                .ToList();
            Assert.NotEmpty(drawn);
            Assert.All(drawn, t => Assert.Equal(color, t.Color?.ToString()));
        }

        Assert.Equal(4, reading.Unselected.Count(t => t.HasHeat));
    }

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{theme}.xaml") },
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") },
        };
        added.ForEach(app.Resources.MergedDictionaries.Add);
        try
        {
            return body();
        }
        finally
        {
            added.ForEach(dictionary => app.Resources.MergedDictionaries.Remove(dictionary));
        }
    }
}
